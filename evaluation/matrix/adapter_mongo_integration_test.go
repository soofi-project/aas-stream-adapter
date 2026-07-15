//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// TestAdapterMongoMatrix drives the S1-S9 catalogue end-to-end against the
// passthrough (mirror) adapter wired to MongoDB (BaSyx Java) → Kafka, asserting
// per-scenario change-type, Kafka key, ObservableReference shape, and payload
// granularity. Task #108; the first matrix cell.
//
// Adapter-flavour collapse: R1-R5 (BasicEventElement registration levels)
// don't apply to the passthrough adapter — it has no registrations and emits
// every observed change. So the per-scenario expectation lives here, in
// adapterMongoExpectations, derived from the MongoDB submodel diff semantics
// (internal/source/mongo/submodel/diff.go: top-level idShort granularity).
//
// S4/S7 are the empirically-settled-in-#108 cells flagged as
// "backend-dependent" in matrix-integration-tests-design.md §9. #109 will
// mirror this expectation for PostgreSQL to keep the two backends uniform
// (see docs/knowledge/findings/mongodb/noop-suppression.md).
func TestAdapterMongoMatrix(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)

	const (
		eventTopic = "matrix-adapter-mongo"
		cpTopic    = "matrix-adapter-mongo-cp"
	)
	createKafkaTopic(t, in.brokers, eventTopic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startAdapter(ctx, t, bin, in, eventTopic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	// Warmup: the adapter live-tails (no backfill), so a submodel created
	// before its change stream opens is missed. Retry a throwaway create
	// (unique id per attempt guarantees a fresh insert → a change event
	// each poll) until an event lands. hasExited is re-checked every
	// iteration so an early adapter crash surfaces immediately with
	// stderr, instead of hanging the full warmup timeout.
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupID := fmt.Sprintf("https://example.com/sm/matrix-warmup-%d", time.Now().UnixNano())
		if err := api.CreateSubmodel(map[string]any{
			"modelType": "Submodel",
			"id":        warmupID,
			"idShort":   "Warmup",
			"submodelElements": []map[string]any{
				{"modelType": "Property", "idShort": "Prop", "valueType": "xs:string", "value": "warmup"},
			},
		}); err != nil {
			return fmt.Errorf("warmup create: %w", err)
		}
		_, err := tryReadOneKafkaMessage(ctx, in.brokers, eventTopic, time.Second)
		return err
	})
	// Wait until the warmup's retry burst has settled, so the first scenario
	// starts against a quiet stream. This does NOT remove anything: the drain
	// reads from offset 0 with no consumer group, so warmup messages stay on
	// the topic and every later drain sees them again. Counting assertions are
	// unaffected because every key is scoped to a unique per-scenario
	// submodel id (warmup keys are matrix-warmup-<nanos>).
	_ = drainKafkaMessages(ctx, in.brokers, eventTopic, 1*time.Second)

	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runAdapterMongoScenario(ctx, t, api, p, in, eventTopic, sc)
		})
	}
}

// adapterExpectation is the per-scenario passthrough-adapter expectation:
// the matrix's R1-R5 dimension collapses because the adapter has no
// registrations — every observed change fires exactly as the MongoDB source
// emits it. See the test header for the rationale.
type adapterExpectation struct {
	// changeType is the suffix of SourceSemanticID after the last '/'
	// ("Created" / "Updated" / "Deleted"). Empty for noEvent scenarios.
	changeType string
	// keySuffix is appended to the submodelID to form the Kafka key of the
	// mutate event (e.g. "/Container"). Empty means whole-submodel event
	// (key == submodelID).
	keySuffix string
	// elementIDShort, when non-empty, asserts the ObservableReference ends
	// with a SubmodelElement key carrying this idShort and the payload is
	// the single element (no submodelElements wrapper). Empty means
	// whole-submodel event: ObservableReference is just the Submodel key,
	// payload carries submodelElements.
	elementIDShort string
	// noEvent signals the mutate is expected to produce NO Kafka event
	// (S7 NoOpWrite). The test writes a barrier submodel after the mutate
	// and asserts the mutated submodel's key count did not grow.
	noEvent bool
}

// adapterMongoExpectations is the per-scenario expectation table for the
// MongoDB + BaSyx-Java + passthrough-adapter cell, derived from the
// top-level-idShort diff granularity of internal/source/mongo/submodel/diff.go.
//
// S4 (ElementCreate) settles empirically here: MongoDB diff is top-level
// only, so adding a child inside Container emits SmeUpdated(Container), not
// SmeCreated(NewProp). #109 must mirror the equivalent behaviour for
// PostgreSQL to keep the two cells uniform.
//
// S7 (NoOpWrite) settles empirically here: a no-op emits no event. Note what
// this cell does and does not prove — a PATCH writing back an identical value
// makes BaSyx rewrite the document byte-identically, so MongoDB logs no oplog
// entry and no change event ever reaches the adapter. S7 is therefore green at
// the MongoDB layer and never exercises the adapter-side suppression in
// internal/source/mongo/submodel/mapping.go (verified in #108 by reverting
// tryDiff and watching S7 stay green). That suppression is pinned by the unit
// test TestDiff_NoOpWriteEmitsNoEvent; this cell pins the observable promise.
// See docs/knowledge/findings/mongodb/noop-suppression.md.
var adapterMongoExpectations = map[string]adapterExpectation{
	"S1": {changeType: "Updated", keySuffix: "/Prop1", elementIDShort: "Prop1"},
	"S2": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S3": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S4": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S5": {changeType: "Created", keySuffix: ""}, // bare smID; payload = whole submodel
	"S6": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S7": {noEvent: true},
	"S8": {changeType: "Updated", keySuffix: ""}, // bare smID; non-element change → SmUpdated whole submodel
	"S9": {changeType: "Updated", keySuffix: "/UnwatchedProp", elementIDShort: "UnwatchedProp"},
}

func runAdapterMongoScenario(ctx context.Context, t *testing.T, api *BasyxAPI, p *adapterProc, in infra, eventTopic string, sc MatrixScenario) {
	t.Helper()

	exp, ok := adapterMongoExpectations[sc.ID]
	if !ok {
		t.Fatalf("no adapter expectation for %s", sc.ID)
	}

	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/matrix-mongo-%s-%d", sc.ID, time.Now().UnixNano()),
	}

	// Seed creates the submodel (except S5 where Seed is a no-op).
	if err := sc.Seed(api, ids); err != nil {
		t.Fatalf("%s: seed: %v", sc.ID, err)
	}
	// Wait for SmCreated(submodelID) to confirm the change stream captured
	// the seed (also rules out an adapter crash between warmup and now).
	if sc.ID != "S5" {
		findKafkaMsgByKey(ctx, t, in.brokers, eventTopic, ids.SubmodelID, 30*time.Second)
	}

	// Mutate.
	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	if exp.noEvent {
		// S7 NoOp: prove the no-op was processed by writing a barrier
		// submodel and waiting for its SmCreated; once the barrier lands,
		// the change stream has advanced past the no-op. The seed create
		// emitted exactly one event keyed on the bare submodelID; the no-op
		// must not have added anything about this submodel — neither another
		// whole-entity SmUpdated (the regression #108 fixes) nor an
		// element-granular SmeUpdated(Prop1), hence the key-space-wide count
		// rather than an exact match on the bare id.
		barrier := ScenarioIDs{
			SubmodelID: ids.SubmodelID + "-barrier-" + strconv.FormatInt(time.Now().UnixNano(), 10),
		}
		barrierCreate := findScenarioByID("S5")
		if err := barrierCreate.Mutate(api, barrier); err != nil {
			t.Fatalf("%s: barrier create: %v", sc.ID, err)
		}
		findKafkaMsgByKey(ctx, t, in.brokers, eventTopic, barrier.SubmodelID, 30*time.Second)
		msgs := drainKafkaMessages(ctx, in.brokers, eventTopic, 1*time.Second)
		if n := countSubmodelKeys(msgs, ids.SubmodelID); n != 1 {
			t.Fatalf("%s: no-op emitted %d extra event(s) about %s (total=%d, want 1 from the seed create only)\nstderr: %s",
				sc.ID, n-1, ids.SubmodelID, n, p.stderrForDiagnostics())
		}
		return
	}

	// For non-noEvent scenarios: wait until the expected number of events
	// with key=key have arrived, then pick the latest. For S8 both seed
	// (SmCreated) and mutate (SmUpdated) carry key=submodelID, so we must
	// wait for the 2nd; for the rest the seed has key=submodelID and the
	// mutate has key=submodelID/Element, so wantCount == 1 picks the only
	// one (the mutate).
	key := ids.SubmodelID + exp.keySuffix
	wantCount := 1
	if exp.keySuffix == "" && sc.ID != "S5" {
		wantCount = 2 // S8: seed SmCreated + mutate SmUpdated, both bare-smID keyed
	}
	msg := pickNthEventByKey(ctx, t, in.brokers, eventTopic, key, wantCount, 30*time.Second)

	// Exactly-once for the mutate's key (S8: exactly 2 with bare smID).
	msgs := drainKafkaMessages(ctx, in.brokers, eventTopic, 1*time.Second)
	if n := countKey(msgs, key); n != wantCount {
		t.Errorf("%s: events with key %s = %d, want exactly %d", sc.ID, key, n, wantCount)
	}

	payload := decodePayload(t, msg)

	// SourceSemanticID ends with /<changeType>.
	if !strings.HasSuffix(payload.SourceSemanticID, "/"+exp.changeType) {
		t.Errorf("%s: SourceSemanticID = %q, want suffix /%s", sc.ID, payload.SourceSemanticID, exp.changeType)
	}

	// ObservableReference shape.
	keys := observableKeys(payload.Observable)
	if len(keys) == 0 {
		t.Fatalf("%s: empty ObservableReference", sc.ID)
	}
	if keys[0].Type != "Submodel" || keys[0].Value != ids.SubmodelID {
		t.Errorf("%s: ObservableReference[0] = %s:%s, want Submodel:%s", sc.ID, keys[0].Type, keys[0].Value, ids.SubmodelID)
	}
	switch {
	case exp.elementIDShort != "":
		if len(keys) != 2 {
			t.Errorf("%s: ObservableReference len = %d, want 2 (Submodel + SubmodelElement)", sc.ID, len(keys))
		} else if keys[1].Type != "SubmodelElement" || keys[1].Value != exp.elementIDShort {
			t.Errorf("%s: ObservableReference[1] = %s:%s, want SubmodelElement:%s",
				sc.ID, keys[1].Type, keys[1].Value, exp.elementIDShort)
		}
	default:
		if len(keys) != 1 {
			t.Errorf("%s: ObservableReference len = %d, want 1 (Submodel only for a whole-submodel event)", sc.ID, len(keys))
		}
	}

	// Payload granularity.
	body, ok := payload.Payload.(map[string]any)
	if !ok {
		t.Fatalf("%s: payload is %T, want map[string]any", sc.ID, payload.Payload)
	}
	switch {
	case exp.elementIDShort != "":
		// Element-granular: payload is the single element with its idShort
		// and NO submodelElements wrapper. A submodelElements key here
		// would mean a whole-submodel fallback slipped through.
		if idShort, _ := body["idShort"].(string); idShort != exp.elementIDShort {
			t.Errorf("%s: payload idShort = %v, want %s", sc.ID, body["idShort"], exp.elementIDShort)
		}
		if _, leaked := body["submodelElements"]; leaked {
			t.Errorf("%s: element-granular payload unexpectedly carries submodelElements (whole-submodel fallback?)", sc.ID)
		}
	default:
		// Whole-submodel: payload carries the submodel with submodelElements.
		if _, missing := body["submodelElements"]; !missing {
			t.Errorf("%s: whole-submodel payload missing submodelElements", sc.ID)
		}
	}
}

// pickNthEventByKey waits until at least n events with the given key have
// arrived on the topic, then drains and returns the n-th (the latest of the
// first n). Used to wait specifically for the mutate's event in scenarios
// where the seed create carries the same key (S8).
func pickNthEventByKey(ctx context.Context, t *testing.T, brokers, topic, key string, n int, timeout time.Duration) kafka.Message {
	t.Helper()
	var matched []kafka.Message
	eventually(t, timeout, func() error {
		matched = matched[:0]
		for _, m := range drainKafkaMessages(ctx, brokers, topic, 1*time.Second) {
			if string(m.Key) == key {
				matched = append(matched, m)
			}
		}
		if len(matched) < n {
			return fmt.Errorf("only %d event(s) with key %s on %s so far, waiting for %d", len(matched), key, topic, n)
		}
		return nil
	})
	return matched[n-1]
}

// findScenarioByID returns the matrix catalogue entry with the given ID
// (e.g. "S5"). Used to drive another scenario's Mutate as a barrier writer.
// Panics on not-found because the catalogue is statically defined and a
// missing entry is a programmer error, not a runtime condition.
func findScenarioByID(id string) MatrixScenario {
	for _, s := range Scenarios {
		if s.ID == id {
			return s
		}
	}
	panic(fmt.Sprintf("matrix: scenario %q not found — catalogue/scenario.go is out of sync", id))
}
