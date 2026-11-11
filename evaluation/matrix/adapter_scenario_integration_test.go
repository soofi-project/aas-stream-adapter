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

// runAdapterScenario drives one S1-S9 scenario end-to-end against a live
// passthrough adapter, asserting per-scenario change-type, Kafka key,
// ObservableReference shape and payload granularity. Shared by the MongoDB and
// PostgreSQL cells: both run the same catalogue and settle granularity per
// backend in their own expectation table (adapterMongoExpectations /
// adapterPostgresExpectations). idPrefix namespaces submodel ids per cell so
// two cells' drains never collide.
//
// Two branches are backend-dependent and settle out of the expectation table
// rather than the catalogue:
//
//   - noEvent (MongoDB's S7): prove the no-op was processed by writing a
//     barrier submodel and asserting the mutated submodel's key count did not
//     grow. PostgreSQL has no noEvent row today, but the branch is there so a
//     cell that gains one does not have to re-invent the barrier.
//
//   - changeType == "Deleted" (PostgreSQL's S8): SmDeleted events carry no
//     payload body — the adapter never re-queries a deleted row.
func runAdapterScenario(ctx context.Context, t *testing.T, api *BasyxAPI, p *adapterProc, brokers, eventTopic, idPrefix string, expectations map[string]adapterExpectation, sc MatrixScenario) {
	t.Helper()

	exp, ok := expectations[sc.ID]
	if !ok {
		t.Fatalf("no adapter expectation for %s", sc.ID)
	}

	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/%s-%s-%d", idPrefix, sc.ID, time.Now().UnixNano()),
	}

	// Seed creates the submodel (except S5 where Seed is a no-op).
	if err := sc.Seed(api, ids); err != nil {
		t.Fatalf("%s: seed: %v", sc.ID, err)
	}
	// Wait for SmCreated(submodelID) to confirm the change stream captured
	// the seed (also rules out an adapter crash between warmup and now).
	if sc.ID != "S5" {
		findKafkaMsgByKey(ctx, t, brokers, eventTopic, ids.SubmodelID, 30*time.Second)
	}

	// Mutate.
	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	if exp.noEvent {
		// The no-op must not produce ANY event about the mutated submodel,
		// neither a whole-entity SmUpdated nor an element-granular
		// SmeUpdated. The seed create emitted exactly one event keyed on the
		// bare submodelID; the barrier write proves the change stream has
		// advanced past the no-op, so the key-space-wide count must still be 1.
		barrier := ScenarioIDs{
			SubmodelID: ids.SubmodelID + "-barrier-" + strconv.FormatInt(time.Now().UnixNano(), 10),
		}
		barrierCreate := findScenarioByID("S5")
		if err := barrierCreate.Mutate(api, barrier); err != nil {
			t.Fatalf("%s: barrier create: %v", sc.ID, err)
		}
		findKafkaMsgByKey(ctx, t, brokers, eventTopic, barrier.SubmodelID, 30*time.Second)
		msgs := drainKafkaMessages(ctx, brokers, eventTopic, 1*time.Second)
		if n := countSubmodelKeys(msgs, ids.SubmodelID); n != 1 {
			t.Fatalf("%s: no-op emitted %d extra event(s) about %s (total=%d, want 1 from the seed create only)\nstderr: %s",
				sc.ID, n-1, ids.SubmodelID, n, p.stderrForDiagnostics())
		}
		return
	}

	// For non-noEvent scenarios: wait until the expected number of events
	// with key=key have arrived, then pick the latest. For S8 both seed
	// (SmCreated) and mutate (SmUpdated/SmDeleted) carry key=submodelID, so we
	// must wait for the 2nd; for the rest the seed has key=submodelID and the
	// mutate has key=submodelID/Element, so wantCount == 1 picks the only one.
	key := ids.SubmodelID + exp.keySuffix
	wantCount := 1
	if exp.keySuffix == "" && sc.ID != "S5" {
		wantCount = 2 // S8: seed SmCreated + mutate, both bare-smID keyed
	}
	msg := pickNthEventByKey(ctx, t, brokers, eventTopic, key, wantCount, 30*time.Second)

	// Exactly-once for the mutate's key (S8: exactly 2 with bare smID).
	msgs := drainKafkaMessages(ctx, brokers, eventTopic, 1*time.Second)
	if n := countKey(msgs, key); n != wantCount {
		t.Errorf("%s: events with key %s = %d, want exactly %d", sc.ID, key, n, wantCount)
	}

	payload := decodePayload(t, msg)

	// changeType ends with /<changeType>.
	if !strings.HasSuffix(payload.ChangeType, "/"+exp.changeType) {
		t.Errorf("%s: changeType = %q, want suffix /%s", sc.ID, payload.ChangeType, exp.changeType)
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
			t.Errorf("%s: ObservableReference len = %d, want 2 (Submodel + the element)", sc.ID, len(keys))
		} else if want := segmentType(exp.elementIDShort); keys[1].Type != want || keys[1].Value != exp.elementIDShort {
			t.Errorf("%s: ObservableReference[1] = %s:%s, want %s:%s (concrete key type)",
				sc.ID, keys[1].Type, keys[1].Value, want, exp.elementIDShort)
		}
	default:
		if len(keys) != 1 {
			t.Errorf("%s: ObservableReference len = %d, want 1 (Submodel only for a whole-submodel event)", sc.ID, len(keys))
		}
	}

	if exp.changeType == "Deleted" {
		// SmDeleted events carry no payload body — the adapter never
		// re-queries a deleted row. See the S8 comment on
		// adapterPostgresExpectations for why S8 lands here.
		if payload.Payload != nil {
			t.Errorf("%s: payload = %v, want nil for a Deleted event", sc.ID, payload.Payload)
		}
		return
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
