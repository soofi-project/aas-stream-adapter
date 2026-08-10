//go:build integration

package matrix

import (
	"context"
	"fmt"
	"os"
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

	// Warm up the adapter's change stream: it live-tails, so a submodel created
	// before the stream opens is missed and a fresh create is what proves the
	// stream is open.
	//
	// Unlike the other cells this reuses one id and re-PATCHes it instead of
	// creating a new submodel per attempt. Every drain in this test re-reads its
	// topic from offset 0, so warmup traffic is paid for again on each of the
	// ~8 drains per case; a warmup that created dozens of submodels would make
	// the whole run quadratic in how long the adapter took to come up.
	warmupID := fmt.Sprintf("https://example.com/sm/semantics-warmup-%d", time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(warmupID, "warmup")); err != nil {
		t.Fatalf("warmup create: %v", err)
	}
	warmupSeq := 0
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupSeq++
		// A distinct value each attempt keeps this a real state change, so the
		// no-op suppression cannot swallow the very event being waited for.
		if err := api.PatchElementValue(warmupID, fmt.Sprintf("warmup-%d", warmupSeq), "Prop1"); err != nil {
			return fmt.Errorf("warmup patch: %w", err)
		}
		_, err := tryReadOneKafkaMessage(ctx, in.brokers, cdcTopic, time.Second)
		return err
	})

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

	for _, r := range results {
		if !r.Confirmed() {
			t.Errorf("%s %s: prediction refuted — native=%d cdc=%d, predicted native=%v cdc=%v.\n"+
				"This is a result, not necessarily a bug: record it in the finding.",
				r.Case.ID, r.Case.Name, r.Native.Count, r.CDC.Count, r.Case.ExpectNative, r.Case.ExpectCDC)
		}
	}

	// A -run filter that selects one case leaves the cross-case conclusions
	// unsupportable, so they are skipped rather than reported as failures — a
	// case that actually failed has already failed its own subtest.
	if len(results) != len(DivergenceCases) {
		t.Logf("only %d of %d cases ran (filtered?); skipping the report and the "+
			"cross-case assertions, which need the full catalogue",
			len(results), len(DivergenceCases))
		return
	}

	report := RenderDivergenceReport(results)
	t.Logf("\n%s", report)
	if out := os.Getenv("SEMANTICS_REPORT_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(report), 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
		t.Logf("report written: %s", out)
	}

	// The paper's claim is specifically that the divergence goes BOTH ways —
	// one direction alone would read as a feature gap. Counting divergences
	// would not distinguish that, so the directions are counted separately, and
	// from the measurement rather than from the predictions.
	var nativeOnly, cdcOnly int
	for _, r := range results {
		switch {
		case r.Native.Count > 0 && r.CDC.Count == 0:
			nativeOnly++
		case r.CDC.Count > 0 && r.Native.Count == 0:
			cdcOnly++
		}
	}
	if nativeOnly == 0 {
		t.Errorf("no case where only BaSyx emitted; the over-emission direction is unsupported by this run")
	}
	if cdcOnly == 0 {
		t.Errorf("no case where only the adapter emitted; the out-of-band direction is unsupported by this run")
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
	// Wait for an event about THIS submodel, not merely for the topic to be
	// non-empty: the warmup above already created submodels over REST, so a
	// bare non-empty check would pass on warmup traffic and prove nothing about
	// the PATCH path that D1 and D3 depend on.
	waitForNativeEventAbout(ctx, t, in, id, 90*time.Second)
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
	// mutation. Record the offset watermark rather than a count: drains re-read
	// from offset 0 every time, so a positional "subtract what was there"
	// scheme would mislabel evidence whenever two drains disagreed.
	beforeNative := MaxOffset(MessagesAbout(drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second), smID))
	beforeCDC := MaxOffset(MessagesAbout(drainKafkaMessages(ctx, in.brokers, cdcTopic, time.Second), smID))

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

	// The barrier above was confirmed by separate readers. That is not enough:
	// the drains that actually produce the numbers are fresh single-shot reads,
	// and a truncated one would turn a missing mutation event into a reported
	// absence — precisely the result this case exists to establish. Since the
	// mutation necessarily precedes the barrier on the partition, requiring the
	// barrier *in the counting drain itself* proves that drain ran to the end.
	nativeAll := drainCountingTopic(ctx, t, in, basyxEventTopic, barrierID, c.ID, "native")
	cdcAll := drainCountingTopic(ctx, t, in, cdcTopic, barrierID, c.ID, "cdc")

	return CaseResult{
		Case:   c,
		Native: ObservedAfter(ObserverNative, MessagesAbout(nativeAll, smID), beforeNative),
		CDC:    ObservedAfter(ObserverCDC, MessagesAbout(cdcAll, smID), beforeCDC),
	}
}

// drainCountingTopic reads the topic for counting and refuses to return a drain
// that did not reach the barrier, retrying rather than reporting a truncated
// read as evidence.
func drainCountingTopic(ctx context.Context, t *testing.T, in infra, topic, barrierID, caseID, label string) []kafka.Message {
	t.Helper()
	var msgs []kafka.Message
	eventually(t, 60*time.Second, func() error {
		msgs = drainKafkaMessages(ctx, in.brokers, topic, time.Second)
		if CountMessagesAbout(msgs, barrierID) == 0 {
			return fmt.Errorf("%s: %s counting drain of %s did not reach the barrier %s — a truncated drain would report an absence that is an artefact",
				caseID, label, topic, barrierID)
		}
		return nil
	})
	return msgs
}

// waitForNativeEventAbout blocks until BaSyx's own topic carries a message
// mentioning submodelID.
func waitForNativeEventAbout(ctx context.Context, t *testing.T, in infra, submodelID string, timeout time.Duration) {
	t.Helper()
	eventually(t, timeout, func() error {
		msgs := drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second)
		if CountMessagesAbout(msgs, submodelID) == 0 {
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

	// Read the field first. $set happily *creates* a path that does not exist,
	// which would report ModifiedCount 1 while overwriting nothing — the guards
	// below would pass on a document whose shape had changed, and the case
	// would be measuring a write to a field BaSyx does not read.
	var before struct {
		SubmodelElements []struct {
			Value string `bson:"value"`
		} `bson:"submodelElements"`
	}
	if err := coll.FindOne(ctx, bson.M{"_id": submodelID}).Decode(&before); err != nil {
		t.Fatalf("out-of-band: read %s before update: %v", submodelID, err)
	}
	if len(before.SubmodelElements) == 0 {
		t.Fatalf("out-of-band: %s has no submodelElements — the document shape is not what this case assumes", submodelID)
	}
	if before.SubmodelElements[0].Value == value {
		t.Fatalf("out-of-band: submodelElements.0.value is already %q, so the update would not be a state change", value)
	}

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
