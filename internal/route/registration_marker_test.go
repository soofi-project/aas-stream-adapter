package route

import (
	"context"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// routeAfterAwait runs Await and Route for it in the background, as mirror.Run
// does, and returns the routed events.
func routeAfterAwait(t *testing.T, r *BasicEventElementRouter, it mirror.StreamItem) <-chan []mirror.RoutedEvent {
	routed := make(chan []mirror.RoutedEvent, 1)
	go func() {
		if err := r.Await(context.Background(), it); err != nil {
			t.Errorf("Await: %v", err)
		}
		out, err := r.Route(context.Background(), it.Event)
		if err != nil {
			t.Errorf("Route: %v", err)
		}
		routed <- out
	}()
	return routed
}

// #248, change perspective: commit 2 writes a BasicEventElement observing
// Temp into an existing submodel together with a change of Temp (one commit,
// the source marks it). The pipeline reaches it before the Maintainer applied
// it. Held until the Maintainer applied commit 2, the change is routed to the
// new registration instead of being dropped.
func TestRoute_ChangeMode_MarkedCommitWaitsForItsRegistration(t *testing.T) {
	applied := NewWatermark(numericCompare)
	applied.Advance("1")
	r := &BasicEventElementRouter{Index: NewIndex(), Barrier: applied, BarrierTimeout: 5 * time.Second}
	ev := smeEventOfType(event.SmeUpdated, "urn:sm:1", "Temp")

	routed := routeAfterAwait(t, r, mirror.StreamItem{Event: ev, CommitID: "2", ChangesRegistrations: true})
	select {
	case out := <-routed:
		t.Fatalf("routed %v before the Maintainer applied the marked commit", out)
	case <-time.After(50 * time.Millisecond):
	}
	r.Index.SetSubmodel("urn:sm:1", []scanner.DiscoveredEventElement{beeElem("urn:sm:1", "Temp", "Evt", "t")})
	applied.Advance("2")
	select {
	case out := <-routed:
		if len(out) != 1 {
			t.Fatalf("routed %d events, want 1 to the new registration", len(out))
		}
	case <-time.After(time.Second):
		t.Fatal("event not routed after the Maintainer caught up")
	}
	if r.BarrierTimeoutCount() != 0 {
		t.Errorf("BarrierTimeoutCount = %d, want 0", r.BarrierTimeoutCount())
	}
}

// Across commits: the marked commit 2 (BasicEventElement added, nothing it
// observes changed yet) is held, so commit 3, the first write to the newly
// observed element, unmarked, is routed after the Maintainer applied commit 2
// and reaches the registration. Run's order is reproduced by routing commit 3
// only after commit 2 came back.
func TestRoute_ChangeMode_WriteAfterMarkedCommitReachesNewRegistration(t *testing.T) {
	applied := NewWatermark(numericCompare)
	applied.Advance("1")
	r := &BasicEventElementRouter{Index: NewIndex(), Barrier: applied, BarrierTimeout: 5 * time.Second}

	beeAdded := routeAfterAwait(t, r, mirror.StreamItem{
		Event: smeEventOfType(event.SmeUpdated, "urn:sm:1", "Events"), CommitID: "2", ChangesRegistrations: true,
	})
	select {
	case out := <-beeAdded:
		t.Fatalf("marked commit routed (%v) before the Maintainer applied it", out)
	case <-time.After(50 * time.Millisecond):
	}
	r.Index.SetSubmodel("urn:sm:1", []scanner.DiscoveredEventElement{beeElem("urn:sm:1", "Temp", "Evt", "t")})
	applied.Advance("2")
	select {
	case <-beeAdded:
	case <-time.After(time.Second):
		t.Fatal("marked commit not released after the Maintainer caught up")
	}

	write := routeAfterAwait(t, r, mirror.StreamItem{Event: smeEventOfType(event.SmeUpdated, "urn:sm:1", "Temp"), CommitID: "3"})
	select {
	case out := <-write:
		if len(out) != 1 {
			t.Fatalf("write after the marked commit routed %d events, want 1", len(out))
		}
	case <-time.After(time.Second):
		t.Fatal("unmarked write was held")
	}
}

// An ordinary element write, unmarked, is never held in the change
// perspective, even with the Maintainer behind.
func TestRoute_ChangeMode_UnmarkedElementEventNeverWaits(t *testing.T) {
	applied := NewWatermark(numericCompare)
	applied.Advance("1")
	r := &BasicEventElementRouter{Index: NewIndex(), Barrier: applied, BarrierTimeout: 5 * time.Second}
	for _, typ := range []event.SubmodelEventType{event.SmeCreated, event.SmeUpdated, event.SmeDeleted} {
		start := time.Now()
		if err := r.Await(context.Background(), mirror.StreamItem{Event: smeEventOfType(typ, "urn:sm:1", "Temp"), CommitID: "9"}); err != nil {
			t.Fatalf("Await(%v) = %v", typ, err)
		}
		if waited := time.Since(start); waited > time.Second {
			t.Errorf("Await(%v) waited %v, want no wait", typ, waited)
		}
	}
	if r.BarrierTimeoutCount() != 0 {
		t.Errorf("BarrierTimeoutCount = %d, want 0 (nothing held)", r.BarrierTimeoutCount())
	}
}

// The gate: a marked commit holds every element event type in the change
// perspective; a submodel delete is never held, marked or not.
func TestCommitGate_MarkedCommitHoldsElementEvents(t *testing.T) {
	g := &commitGate{}
	for _, typ := range []event.SubmodelEventType{event.SmeCreated, event.SmeUpdated, event.SmeDeleted} {
		if !g.gates(&event.SubmodelEvent{Type: typ}, true) {
			t.Errorf("gates(%v, marked) = false, want true", typ)
		}
		if g.gates(&event.SubmodelEvent{Type: typ}, false) {
			t.Errorf("gates(%v, unmarked) = true, want false in the change perspective", typ)
		}
	}
	if g.gates(&event.SubmodelEvent{Type: event.SmDeleted}, true) {
		t.Errorf("gates(SmDeleted, marked) = true, want false")
	}
}
