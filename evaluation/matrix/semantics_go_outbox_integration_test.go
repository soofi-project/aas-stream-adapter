//go:build integration

package matrix

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

// TestSemanticsDivergenceGoOutbox is TestSemanticsDivergence for BaSyx Go: it
// characterizes what BaSyx Go v1.1.6's event outbox and this adapter observe
// for the same mutation on one PostgreSQL stack, both live at once on separate
// topics.
//
// The question is the one the matrix's S7 cell raises for BaSyx Java: does the
// server's own eventing report the operation it executed or the content it
// stored? On MongoDB the answer came from BaSyx Java's decorator. This run asks
// the outbox, which BaSyx Go writes in the model transaction.
//
// Unlike BaSyx Java's single publisher, the outbox delivers different
// submodels concurrently (four workers per sink), so a barrier write on another
// submodel can overtake the mutation's event. The barrier is therefore paired
// with the outbox table itself: the outbox deletes a row once its sink
// acknowledged it, so an empty event_outbox after the barrier means every event
// enqueued before it is on the topic.
//
// The run writes its evidence to SEMANTICS_GO_OUTBOX_REPORT_OUT if set.
func TestSemanticsDivergenceGoOutbox(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t, withGoOutboxKafka())

	const cdcTopic = "matrix-semantics-pg-cdc"
	const cpTopic = "matrix-semantics-pg-cp"
	createKafkaTopic(t, in.brokers, cdcTopic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "submodel", cdcTopic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	// startPostgresAdapter already waits until the slot exists, so a write from
	// here on is captured. The warmup only proves the pipeline publishes, with
	// a distinct value each attempt so the adapter's no-op suppression cannot
	// swallow the event being waited for.
	warmupID := fmt.Sprintf("https://example.com/sm/semantics-pg-warmup-%d", time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(warmupID, "warmup")); err != nil {
		t.Fatalf("warmup create: %v", err)
	}
	warmupSeq := 0
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupSeq++
		if err := api.PatchElementValue(warmupID, fmt.Sprintf("warmup-%d", warmupSeq), "Prop1"); err != nil {
			return fmt.Errorf("warmup patch: %w", err)
		}
		_, err := tryReadOneKafkaMessage(ctx, in.brokers, cdcTopic, time.Second)
		return err
	})

	// Gate: the outbox is live, and one ordinary PATCH yields exactly one
	// outbox event. G1 reads "an event after the no-op" as the no-op's own, so
	// a write that produced two events would make that reading unsound.
	assertGoOutboxOneEventPerPatch(ctx, t, api, in)

	var results []CaseResult
	for _, c := range GoOutboxDivergenceCases {
		c := c
		t.Run(c.ID+"_"+c.Name, func(t *testing.T) {
			results = append(results, runGoOutboxDivergenceCase(ctx, t, api, in, cdcTopic, c))
		})
	}

	for _, r := range results {
		if !r.Confirmed() {
			t.Errorf("%s %s: prediction refuted — outbox=%d cdc=%d, predicted outbox=%v cdc=%v.\n"+
				"This is a result, not necessarily a bug: record it in the finding.",
				r.Case.ID, r.Case.Name, r.Native.Count, r.CDC.Count, r.Case.ExpectNative, r.Case.ExpectCDC)
		}
	}

	if len(results) != len(GoOutboxDivergenceCases) {
		t.Logf("only %d of %d cases ran (filtered?); skipping the report",
			len(results), len(GoOutboxDivergenceCases))
		return
	}

	report := RenderDivergenceReport(results)
	t.Logf("\n%s", report)
	if out := os.Getenv("SEMANTICS_GO_OUTBOX_REPORT_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(report), 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
		t.Logf("report written: %s", out)
	}
}

// assertGoOutboxOneEventPerPatch seeds a submodel, PATCHes it to a new value,
// and requires exactly one outbox event about it after the seed's.
func assertGoOutboxOneEventPerPatch(ctx context.Context, t *testing.T, api *BasyxAPI, in pgInfra) {
	t.Helper()
	id := fmt.Sprintf("https://example.com/sm/semantics-pg-gate-%d", time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(id, "before")); err != nil {
		t.Fatalf("outbox gate: seed: %v", err)
	}
	waitForOutboxEventAbout(ctx, t, in, id, 90*time.Second)
	waitForOutboxDrained(ctx, t, in, 60*time.Second)
	before := MaxOffset(MessagesAbout(drainKafkaMessages(ctx, in.brokers, goOutboxTopic, time.Second), id))

	if err := api.PatchElementValue(id, "after", "Prop1"); err != nil {
		t.Fatalf("outbox gate: patch: %v", err)
	}
	waitForOutboxDrained(ctx, t, in, 60*time.Second)
	var got ObservedEvent
	eventually(t, 30*time.Second, func() error {
		got = ObservedAfter(ObserverGoOutbox,
			MessagesAbout(drainKafkaMessages(ctx, in.brokers, goOutboxTopic, time.Second), id), before)
		if got.Count == 0 {
			return fmt.Errorf("no outbox event about %s after its PATCH yet", id)
		}
		return nil
	})
	if got.Count != 1 {
		t.Fatalf("outbox gate: one ordinary PATCH yielded %d outbox events, want 1 — "+
			"G1 cannot attribute an event to the no-op then\nsample: %s", got.Count, got.Sample)
	}
}

// runGoOutboxDivergenceCase seeds a fresh submodel, applies the case's
// mutation, then reads both topics and reports what each observer saw about
// that submodel.
func runGoOutboxDivergenceCase(ctx context.Context, t *testing.T, api *BasyxAPI, in pgInfra, cdcTopic string, c DivergenceCase) CaseResult {
	t.Helper()

	smID := fmt.Sprintf("https://example.com/sm/semantics-pg-%s-%d", c.ID, time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(smID, "initial")); err != nil {
		t.Fatalf("%s: seed: %v", c.ID, err)
	}
	// Both observers must be caught up on the seed before the mutation, or a
	// late seed event would be counted as the mutation's.
	findKafkaMsgByKey(ctx, t, in.brokers, cdcTopic, smID, 60*time.Second)
	waitForOutboxEventAbout(ctx, t, in, smID, 60*time.Second)
	waitForOutboxDrained(ctx, t, in, 60*time.Second)

	beforeOutbox := MaxOffset(MessagesAbout(drainKafkaMessages(ctx, in.brokers, goOutboxTopic, time.Second), smID))
	beforeCDC := MaxOffset(MessagesAbout(drainKafkaMessages(ctx, in.brokers, cdcTopic, time.Second), smID))

	switch c.ID {
	case "G1": // no-op: write back the value it already has
		if err := api.PatchElementValue(smID, "initial", "Prop1"); err != nil {
			t.Fatalf("%s: no-op patch: %v", c.ID, err)
		}
	case "G2": // ordinary write
		if err := api.PatchElementValue(smID, "changed", "Prop1"); err != nil {
			t.Fatalf("%s: patch: %v", c.ID, err)
		}
	default:
		t.Fatalf("%s: no mutation wired for this case", c.ID)
	}

	// Barrier: a write on another submodel. The adapter publishes in commit
	// order, so once the barrier is on its topic, the mutation's event is too,
	// if there is one. The outbox may deliver the barrier first, so its side
	// ends at an empty outbox table instead, after the barrier was seen.
	barrierID := fmt.Sprintf("https://example.com/sm/semantics-pg-barrier-%s-%d", c.ID, time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(barrierID, "barrier")); err != nil {
		t.Fatalf("%s: barrier: %v", c.ID, err)
	}
	findKafkaMsgByKey(ctx, t, in.brokers, cdcTopic, barrierID, 60*time.Second)
	waitForOutboxEventAbout(ctx, t, in, barrierID, 60*time.Second)
	waitForOutboxDrained(ctx, t, in, 60*time.Second)

	outboxAll := drainGoOutboxCountingTopic(ctx, t, in, goOutboxTopic, barrierID, c.ID, "outbox")
	cdcAll := drainGoOutboxCountingTopic(ctx, t, in, cdcTopic, barrierID, c.ID, "cdc")

	return CaseResult{
		Case:   c,
		Native: ObservedAfter(ObserverGoOutbox, MessagesAbout(outboxAll, smID), beforeOutbox),
		CDC:    ObservedAfter(ObserverCDC, MessagesAbout(cdcAll, smID), beforeCDC),
	}
}

// drainGoOutboxCountingTopic reads topic for counting and refuses a drain that
// did not reach the barrier, so a truncated read cannot pose as an absence.
func drainGoOutboxCountingTopic(ctx context.Context, t *testing.T, in pgInfra, topic, barrierID, caseID, label string) []kafka.Message {
	t.Helper()
	var msgs []kafka.Message
	eventually(t, 60*time.Second, func() error {
		msgs = drainKafkaMessages(ctx, in.brokers, topic, time.Second)
		if CountMessagesAbout(msgs, barrierID) == 0 {
			return fmt.Errorf("%s: %s counting drain of %s did not reach the barrier %s",
				caseID, label, topic, barrierID)
		}
		return nil
	})
	return msgs
}

// waitForOutboxEventAbout blocks until the outbox topic carries a message
// mentioning submodelID (its CloudEvent data names the submodel id).
func waitForOutboxEventAbout(ctx context.Context, t *testing.T, in pgInfra, submodelID string, timeout time.Duration) {
	t.Helper()
	eventually(t, timeout, func() error {
		msgs := drainKafkaMessages(ctx, in.brokers, goOutboxTopic, time.Second)
		if CountMessagesAbout(msgs, submodelID) == 0 {
			return fmt.Errorf("no outbox event about %s on %s yet", submodelID, goOutboxTopic)
		}
		return nil
	})
}

// waitForOutboxDrained blocks until BaSyx Go's event_outbox table is empty.
// The outbox deletes a row only after its sink acknowledged the publish, so an
// empty table means every event enqueued so far is on the topic. A row that
// keeps failing stays in the table, and the wait then fails rather than
// letting the run report an absence.
func waitForOutboxDrained(ctx context.Context, t *testing.T, in pgInfra, timeout time.Duration) {
	t.Helper()
	conn, err := pgx.Connect(ctx, in.postgresHostURI)
	if err != nil {
		t.Fatalf("outbox drain: connect: %v", err)
	}
	defer conn.Close(context.Background())
	eventually(t, timeout, func() error {
		var n int
		if err := conn.QueryRow(ctx, "SELECT count(*) FROM event_outbox").Scan(&n); err != nil {
			return fmt.Errorf("count event_outbox: %w", err)
		}
		if n != 0 {
			return fmt.Errorf("event_outbox still holds %d undelivered rows", n)
		}
		return nil
	})
}
