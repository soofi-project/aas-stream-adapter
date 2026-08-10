//go:build integration

package matrix

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// TestSemanticsDivergence characterizes what BaSyx Java's built-in eventing and
// this adapter actually observe, rather than asserting the difference from the
// architecture alone.
//
// The two answer different questions. BaSyx implements eventing as a decorator
// around the repository operation, so it fires when an API call happened. The
// adapter reads the oplog, so it fires when persisted state changed. The
// divergence therefore runs both ways: a no-op REST write is an API call with
// no state change, and a write applied straight to MongoDB is a state change
// with no API call.
//
// Both mechanisms run at once on one stack, publishing to separate topics, so
// every case is the *same* mutation seen by both. Comparing across two separate
// runs would leave any difference confounded with run-to-run variation.
//
// The run writes its evidence to SEMANTICS_REPORT_OUT if set, which is how the
// finding under docs/knowledge/findings/idta/ is produced.
func TestSemanticsDivergence(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t, withBasyxKafkaEventing())

	const cdcTopic = "matrix-semantics-cdc"
	const cpTopic = "matrix-semantics-cp"
	createKafkaTopic(t, in.brokers, cdcTopic)
	createKafkaTopic(t, in.brokers, cpTopic)
	// BaSyx creates its own topic on first publish, but creating it up front
	// means a case that observes nothing is distinguishable from a case whose
	// topic did not exist yet.
	createKafkaTopic(t, in.brokers, basyxEventTopic)

	bin := buildAdapter(ctx, t)
	p := startAdapter(ctx, t, bin, in, cdcTopic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)
	mc := connectMongo(ctx, t, in.mongoHostURI)

	// Warm up the adapter's change stream the same way the other cells do: it
	// live-tails, so a submodel created before the stream opens is missed.
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupID := fmt.Sprintf("https://example.com/sm/semantics-warmup-%d", time.Now().UnixNano())
		if err := api.CreateSubmodel(seedSubmodel(warmupID, "warmup")); err != nil {
			return fmt.Errorf("warmup create: %w", err)
		}
		_, err := tryReadOneKafkaMessage(ctx, in.brokers, cdcTopic, time.Second)
		return err
	})
	_ = drainKafkaMessages(ctx, in.brokers, cdcTopic, time.Second)

	// Prove the native observer is live before drawing any conclusion from its
	// silence. Without this gate, a BaSyx that never had the Kafka feature
	// enabled would make D1 look like a confirmed prediction and D2 like a
	// second one, and the whole run would be an artefact of a typo.
	assertNativeObserverLive(ctx, t, api, in)

	var results []CaseResult
	for _, c := range DivergenceCases {
		c := c
		t.Run(c.ID+"_"+c.Name, func(t *testing.T) {
			results = append(results, runDivergenceCase(ctx, t, api, mc, in, cdcTopic, c))
		})
	}

	if len(results) != len(DivergenceCases) {
		t.Fatalf("only %d of %d cases produced a result; the report would be partial",
			len(results), len(DivergenceCases))
	}

	report := RenderDivergenceReport(results)
	t.Logf("\n%s", report)
	if out := os.Getenv("SEMANTICS_REPORT_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(report), 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
		t.Logf("report written: %s", out)
	}

	// The paper's claim is that the two mechanisms diverge in both directions.
	// Assert on the measurement, so a run where they agreed everywhere fails
	// loudly instead of producing a report that quietly says nothing.
	var divergent int
	for _, r := range results {
		if r.Divergent() {
			divergent++
		}
		if !r.Confirmed() {
			t.Errorf("%s %s: prediction refuted — native=%d cdc=%d, predicted native=%v cdc=%v.\n"+
				"This is a result, not necessarily a bug: record it in the finding.",
				r.Case.ID, r.Case.Name, r.Native.Count, r.CDC.Count, r.Case.ExpectNative, r.Case.ExpectCDC)
		}
	}
	if divergent < 2 {
		t.Errorf("only %d case(s) diverged; the characterization needs a divergence in each direction", divergent)
	}
}

// assertNativeObserverLive publishes an ordinary REST write and waits for BaSyx
// to emit for it. It is a gate, not a case: every conclusion from a silent
// native observer depends on the observer having worked at all.
func assertNativeObserverLive(ctx context.Context, t *testing.T, api *BasyxAPI, in infra) {
	t.Helper()
	id := fmt.Sprintf("https://example.com/sm/semantics-nativecheck-%d", time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(id, "before")); err != nil {
		t.Fatalf("native-observer check: seed: %v", err)
	}
	if err := api.PatchElementValue(id, "after", "Prop1"); err != nil {
		t.Fatalf("native-observer check: patch: %v", err)
	}
	eventually(t, 90*time.Second, func() error {
		msgs := drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second)
		if len(msgs) == 0 {
			return fmt.Errorf("no message on %q yet — is BASYX_SUBMODELREPOSITORY_FEATURE_KAFKA_ENABLED taking effect?", basyxEventTopic)
		}
		return nil
	})
}

// runDivergenceCase seeds a fresh submodel, applies the case's mutation, then
// reads both topics and reports what each observer saw about that submodel.
func runDivergenceCase(ctx context.Context, t *testing.T, api *BasyxAPI, mc *mongo.Client, in infra, cdcTopic string, c DivergenceCase) CaseResult {
	t.Helper()

	smID := fmt.Sprintf("https://example.com/sm/semantics-%s-%d", c.ID, time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(smID, "initial")); err != nil {
		t.Fatalf("%s: seed: %v", c.ID, err)
	}
	// Wait for the seed on BOTH topics, so the mutation starts from a state
	// where each observer is known to be caught up on this submodel. Otherwise
	// a slow observer's silence after the mutation is indistinguishable from
	// the divergence being measured.
	findKafkaMsgByKey(ctx, t, in.brokers, cdcTopic, smID, 60*time.Second)
	waitForNativeEventAbout(ctx, t, in, smID, 60*time.Second)

	// Everything on either topic up to here belongs to the seed, not the
	// mutation. Record the counts and subtract them below.
	beforeNative := countMessagesAbout(drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second), smID)
	beforeCDC := countMessagesAbout(drainKafkaMessages(ctx, in.brokers, cdcTopic, time.Second), smID)

	switch c.ID {
	case "D1": // no-op: write back the value it already has
		if err := api.PatchElementValue(smID, "initial", "Prop1"); err != nil {
			t.Fatalf("%s: no-op patch: %v", c.ID, err)
		}
	case "D2": // out-of-band: straight into MongoDB, no REST call
		mutateSubmodelInMongo(ctx, t, mc, smID, "out-of-band")
	case "D3": // ordinary write
		if err := api.PatchElementValue(smID, "changed", "Prop1"); err != nil {
			t.Fatalf("%s: patch: %v", c.ID, err)
		}
	default:
		t.Fatalf("%s: no mutation wired for this case", c.ID)
	}

	// A barrier gives the absence assertions a defined end: once an unrelated
	// write has been observed on a topic, that topic has advanced past the
	// mutation, so "nothing arrived" means nothing is coming rather than
	// "nothing yet". Both observers get their own barrier because only a REST
	// write is visible to both.
	barrierID := fmt.Sprintf("https://example.com/sm/semantics-barrier-%s-%d", c.ID, time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(barrierID, "barrier")); err != nil {
		t.Fatalf("%s: barrier: %v", c.ID, err)
	}
	findKafkaMsgByKey(ctx, t, in.brokers, cdcTopic, barrierID, 60*time.Second)
	waitForNativeEventAbout(ctx, t, in, barrierID, 60*time.Second)

	nativeMsgs := messagesAbout(drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second), smID)
	cdcMsgs := messagesAbout(drainKafkaMessages(ctx, in.brokers, cdcTopic, time.Second), smID)

	return CaseResult{
		Case:   c,
		Native: observedFrom(ObserverNative, nativeMsgs, beforeNative),
		CDC:    observedFrom(ObserverCDC, cdcMsgs, beforeCDC),
	}
}

// observedFrom builds the evidence for one observer, discounting the events
// that were already there before the mutation (the seed's).
func observedFrom(o Observer, msgs []kafka.Message, before int) ObservedEvent {
	ev := ObservedEvent{Observer: o, Count: len(msgs) - before}
	if ev.Count < 0 {
		ev.Count = 0
	}
	if ev.Count == 0 {
		return ev
	}
	// The mutation's messages are the ones after the seed's.
	post := msgs[before:]
	keys := make([]string, 0, len(post))
	for _, m := range post {
		keys = append(keys, string(m.Key))
	}
	ev.Keys = dedupeSorted(keys)
	ev.Sample = summarize(post[0])
	return ev
}

// summarize renders a message compactly enough to sit in a committed report
// while still showing what the observer actually said.
func summarize(m kafka.Message) string {
	const max = 400
	body := string(m.Value)
	var probe map[string]any
	if err := json.Unmarshal(m.Value, &probe); err == nil {
		if compact, err := json.Marshal(probe); err == nil {
			body = string(compact)
		}
	}
	if len(body) > max {
		body = body[:max] + "…"
	}
	return fmt.Sprintf("key `%s`, payload `%s`", m.Key, body)
}

// messagesAbout filters to the messages that mention submodelID, in topic
// order. Both observers key on the submodel id (the adapter may append an
// element path), and BaSyx's payload carries the id even where its key does
// not, so the value is checked as well as the key.
func messagesAbout(msgs []kafka.Message, submodelID string) []kafka.Message {
	var out []kafka.Message
	for _, m := range msgs {
		if strings.Contains(string(m.Key), submodelID) || strings.Contains(string(m.Value), submodelID) {
			out = append(out, m)
		}
	}
	return out
}

func countMessagesAbout(msgs []kafka.Message, submodelID string) int {
	return len(messagesAbout(msgs, submodelID))
}

// waitForNativeEventAbout blocks until BaSyx's own topic carries a message
// mentioning submodelID.
func waitForNativeEventAbout(ctx context.Context, t *testing.T, in infra, submodelID string, timeout time.Duration) {
	t.Helper()
	eventually(t, timeout, func() error {
		msgs := drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second)
		if countMessagesAbout(msgs, submodelID) == 0 {
			return fmt.Errorf("no native event about %s on %s yet", submodelID, basyxEventTopic)
		}
		return nil
	})
}

// seedSubmodel is the one-property submodel every case starts from.
func seedSubmodel(id, value string) map[string]any {
	return map[string]any{
		"modelType": "Submodel",
		"id":        id,
		"idShort":   "SemanticsSubmodel",
		"submodelElements": []map[string]any{
			{"modelType": "Property", "idShort": "Prop1", "valueType": "xs:string", "value": value},
		},
	}
}

func connectMongo(ctx context.Context, t *testing.T, uri string) *mongo.Client {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("matrix: connect mongo: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Disconnect(context.Background()); err != nil {
			t.Logf("matrix: disconnect mongo: %v", err)
		}
	})
	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("matrix: ping mongo: %v", err)
	}
	return client
}

// mutateSubmodelInMongo is the out-of-band write: it changes the persisted
// document directly, the way a migration or a second service would, without
// any REST call for a decorator to observe. BaSyx stores the submodel with the
// submodel id as _id.
func mutateSubmodelInMongo(ctx context.Context, t *testing.T, mc *mongo.Client, submodelID, value string) {
	t.Helper()
	coll := mc.Database(basyxDB).Collection(basyxSMColl)
	res, err := coll.UpdateOne(ctx,
		bson.M{"_id": submodelID},
		bson.M{"$set": bson.M{"submodelElements.0.value": value}},
	)
	if err != nil {
		t.Fatalf("out-of-band update: %v", err)
	}
	if res.MatchedCount != 1 {
		t.Fatalf("out-of-band update matched %d documents, want 1 — is _id the submodel id in %s.%s?",
			res.MatchedCount, basyxDB, basyxSMColl)
	}
	if res.ModifiedCount != 1 {
		t.Fatalf("out-of-band update modified %d documents, want 1 — the write must be a real state change",
			res.ModifiedCount)
	}
}
