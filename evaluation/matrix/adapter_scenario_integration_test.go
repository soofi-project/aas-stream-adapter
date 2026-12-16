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
// passthrough adapter, asserting per-scenario change-type, event key,
// ObservableReference shape and payload granularity. Shared by every cell:
// both backends run the same catalogue and settle granularity in their own
// expectation table (adapterMongoExpectations / adapterPostgresExpectations),
// and every transport of a backend shares that table, because the event is
// derived before the sink. Only feed differs per transport. idPrefix
// namespaces submodel ids per cell so two cells' events never collide.
//
// Two branches are backend-dependent and settle out of the expectation table
// rather than the catalogue:
//
//   - noEvent (S7 on both backends): prove the no-op was processed by
//     writing a barrier submodel and asserting the mutated submodel's event
//     count did not grow.
//
//   - changeType == "delete": deleted events carry no payload body — the
//     adapter never re-queries a deleted row.
func runAdapterScenario(t *testing.T, api *BasyxAPI, p *adapterProc, feed adapterFeed, idPrefix string, expectations map[string]adapterExpectation, sc MatrixScenario) {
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
	// Wait for the seed's created event to confirm the change stream captured
	// the seed (also rules out an adapter crash between warmup and now).
	if sc.ID != "S5" {
		awaitEventsByKey(t, p, feed, ids.SubmodelID, 1, 30*time.Second)
	}

	// Mutate.
	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	if exp.noEvent {
		// The no-op must not produce ANY event about the mutated submodel,
		// neither a whole-entity update nor an element-granular one. The seed
		// create emitted exactly one event keyed on the bare submodel id; the
		// barrier write proves the stream has advanced past the no-op, so the
		// count over the submodel's key space must still be 1.
		barrier := ScenarioIDs{
			SubmodelID: ids.SubmodelID + "-barrier-" + strconv.FormatInt(time.Now().UnixNano(), 10),
		}
		barrierCreate := findScenarioByID("S5")
		if err := barrierCreate.Mutate(api, barrier); err != nil {
			t.Fatalf("%s: barrier create: %v", sc.ID, err)
		}
		awaitEventsByKey(t, p, feed, barrier.SubmodelID, 1, 30*time.Second)
		evs := mustFeedEvents(t, feed)
		if n := countSubmodelEvents(evs, ids.SubmodelID); n != 1 {
			t.Fatalf("%s: no-op emitted %d extra event(s) about %s (total=%d, want 1 from the seed create only)\nstderr: %s",
				sc.ID, n-1, ids.SubmodelID, n, p.stderrForDiagnostics())
		}
		return
	}

	// For non-noEvent scenarios: wait until the expected number of events
	// with this key have arrived. For S8 both seed (created) and mutate carry
	// the bare submodel id, so we wait for 2; for the rest the seed has the
	// bare id and the mutate the element key, so 1 is the mutate's event.
	key := ids.SubmodelID + exp.keySuffix
	wantCount := 1
	if exp.keySuffix == "" && sc.ID != "S5" {
		wantCount = 2 // S8: seed created + mutate, both on the bare submodel id
	}
	matched := awaitEventsByKey(t, p, feed, key, wantCount, 30*time.Second)
	msg := mutateEvent(matched, wantCount)

	// Exactly-once for the mutate's key (S8: exactly 2 with the bare id),
	// after a settle that gives a duplicate time to arrive.
	time.Sleep(1 * time.Second)
	if n := countEventKey(mustFeedEvents(t, feed), key); n != wantCount {
		t.Errorf("%s: events with key %s = %d, want exactly %d", sc.ID, key, n, wantCount)
	}

	// The key must be the one the payload names. On Kafka this compares the
	// record key with the observableReference, the derivation the keyless
	// transports rely on; there it holds by construction.
	if derived, err := eventKeyFromPayload(msg.body); err != nil {
		t.Errorf("%s: %v", sc.ID, err)
	} else if derived != msg.key {
		t.Errorf("%s: key %q disagrees with the key %q its observableReference implies", sc.ID, msg.key, derived)
	}

	payload := decodePayloadBytes(t, msg.body)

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
	case exp.elementPath != "":
		segs := strings.Split(exp.elementPath, ".")
		if len(keys) != 1+len(segs) {
			t.Errorf("%s: ObservableReference len = %d, want %d (Submodel + one key per path segment)", sc.ID, len(keys), 1+len(segs))
			break
		}
		for i, seg := range segs {
			if want := segmentType(seg); keys[i+1].Type != want || keys[i+1].Value != seg {
				t.Errorf("%s: ObservableReference[%d] = %s:%s, want %s:%s (concrete key type)",
					sc.ID, i+1, keys[i+1].Type, keys[i+1].Value, want, seg)
			}
		}
	default:
		if len(keys) != 1 {
			t.Errorf("%s: ObservableReference len = %d, want 1 (Submodel only for a whole-submodel event)", sc.ID, len(keys))
		}
	}

	if exp.changeType == "delete" {
		// Deleted events carry no payload body — the adapter never
		// re-queries a deleted row.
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
	case exp.elementPath != "":
		// Element-granular: payload is the single element with its idShort
		// and NO submodelElements wrapper. A submodelElements key here
		// would mean a whole-submodel fallback slipped through.
		segs := strings.Split(exp.elementPath, ".")
		if idShort, _ := body["idShort"].(string); idShort != segs[len(segs)-1] {
			t.Errorf("%s: payload idShort = %v, want %s", sc.ID, body["idShort"], segs[len(segs)-1])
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

// mutateEvent picks the mutation's event among the events with its key. With
// one expected event it is that one. With two (S8: the seed's created event
// and the mutation's, both on the bare submodel id) it is the one that is not
// a created event, chosen by content rather than by position. Every pipeline
// here publishes one event at a time and in log order (the eventing runner
// blocks on each POST), so position would work today; content keeps the pick
// independent of that. The noEvent branch, in contrast, does rely on the
// order: the barrier's arrival is its proof that a no-op event would have
// arrived. If both claim created, the second is returned and the changeType
// assertion reports it.
func mutateEvent(matched []adapterEvent, wantCount int) adapterEvent {
	if wantCount == 1 {
		return matched[0]
	}
	for _, e := range matched {
		if p, ok := tryDecodePayload(e.body); ok && !strings.HasSuffix(p.ChangeType, "/create") {
			return e
		}
	}
	return matched[len(matched)-1]
}

// mustFeedEvents snapshots feed, failing the test on a read error.
func mustFeedEvents(t *testing.T, feed adapterFeed) []adapterEvent {
	t.Helper()
	evs, err := feed.events()
	if err != nil {
		t.Fatalf("matrix: read feed: %v", err)
	}
	return evs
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
