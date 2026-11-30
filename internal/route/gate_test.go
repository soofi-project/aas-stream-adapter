package route

import (
	"context"
	"errors"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// These tests pin commitGate on its own: which events it holds, how long,
// and what a timeout or a shutdown does.

const gateWindow = 50 * time.Millisecond

func gateEvent(typ event.SubmodelEventType) *event.SubmodelEvent {
	return &event.SubmodelEvent{Type: typ, SubmodelID: "urn:sm:1", Submodel: aastypes.NewSubmodel("urn:sm:1")}
}

// assertNotHeld checks that await lets ev pass at once: no error, well
// before the gate's timeout, and no timeout counted. A held event would
// instead wait for the timeout and then also return nil.
func assertNotHeld(t *testing.T, g *commitGate, ev event.Event) {
	t.Helper()
	before := g.timeoutCount()
	start := time.Now()
	if err := g.await(context.Background(), ev, "7", false); err != nil {
		t.Fatalf("await(%T) = %v, want nil", ev, err)
	}
	if waited := time.Since(start); waited > time.Second {
		t.Fatalf("await(%T) took %v, want it to return at once", ev, waited)
	}
	if g.timeoutCount() != before || g.consumeTimedOut() {
		t.Fatalf("await(%T) counted a timeout, want it not held at all", ev)
	}
}

// awaitAsync runs g.await in the background and returns its result channel.
func awaitAsync(g *commitGate, ctx context.Context, ev event.Event, commitID string) <-chan error {
	done := make(chan error, 1)
	go func() { done <- g.await(ctx, ev, commitID, false) }()
	return done
}

// Creates and updates wait until the Maintainer has applied their commit.
func TestCommitGate_HoldsCreateAndUpdateUntilApplied(t *testing.T) {
	for _, typ := range []event.SubmodelEventType{event.SmCreated, event.SmUpdated} {
		t.Run(typ.String(), func(t *testing.T) {
			applied := NewWatermark(numericCompare)
			g := &commitGate{applied: applied, timeout: 5 * time.Second}
			done := awaitAsync(g, context.Background(), gateEvent(typ), "7")

			select {
			case err := <-done:
				t.Fatalf("await returned %v before the commit was applied", err)
			case <-time.After(gateWindow):
			}
			applied.Advance("7")
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("await = %v, want nil", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("await did not return after the commit was applied")
			}
			if g.consumeTimedOut() || g.timeoutCount() != 0 {
				t.Error("a satisfied wait must not count as a timeout")
			}
		})
	}
}

// A delete is never held: the delete direction is closed on the Maintainer
// side, which waits for confirmRouted.
func TestCommitGate_NeverHoldsSubmodelDelete(t *testing.T) {
	g := &commitGate{applied: NewWatermark(numericCompare), timeout: 5 * time.Second}
	assertNotHeld(t, g, gateEvent(event.SmDeleted))
}

// Element events are held only with holdElementEvents (the observable
// perspective): an element write can add a registration the Maintainer has
// not applied yet.
func TestCommitGate_HoldsElementEventsOnlyWhenAsked(t *testing.T) {
	for _, typ := range []event.SubmodelEventType{event.SmeCreated, event.SmeUpdated, event.SmeDeleted} {
		t.Run(typ.String(), func(t *testing.T) {
			assertNotHeld(t, &commitGate{applied: NewWatermark(numericCompare), timeout: 5 * time.Second}, gateEvent(typ))

			applied := NewWatermark(numericCompare)
			held := &commitGate{applied: applied, timeout: 5 * time.Second, holdElementEvents: true}
			done := awaitAsync(held, context.Background(), gateEvent(typ), "7")
			select {
			case err := <-done:
				t.Fatalf("with holdElementEvents: await returned %v before the commit was applied", err)
			case <-time.After(gateWindow):
			}
			applied.Advance("7")
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("await = %v, want nil", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("await did not return after the commit was applied")
			}
		})
	}
	// A delete is never held, also with holdElementEvents.
	assertNotHeld(t, &commitGate{applied: NewWatermark(numericCompare), timeout: 5 * time.Second, holdElementEvents: true},
		gateEvent(event.SmDeleted))
}

// AAS and ConceptDescription events are never held, nor is anything when no
// applied watermark is configured.
func TestCommitGate_IgnoresOtherEventsAndMissingWatermark(t *testing.T) {
	g := &commitGate{applied: NewWatermark(numericCompare), timeout: 5 * time.Second, holdElementEvents: true}
	for _, ev := range []event.Event{
		&event.AasEvent{Type: event.AasUpdated},
		&event.ConceptDescriptionEvent{Type: event.CdUpdated},
		(*event.SubmodelEvent)(nil),
	} {
		assertNotHeld(t, g, ev)
	}
	assertNotHeld(t, &commitGate{timeout: 5 * time.Second}, gateEvent(event.SmCreated))
}

// A timeout lets routing proceed: no error, one counted timeout, and the
// record is consumed exactly once.
func TestCommitGate_TimeoutProceedsAndIsConsumedOnce(t *testing.T) {
	g := &commitGate{applied: NewWatermark(numericCompare), timeout: gateWindow}
	if err := g.await(context.Background(), gateEvent(event.SmUpdated), "7", false); err != nil {
		t.Fatalf("await = %v, want nil after a timeout", err)
	}
	if got := g.timeoutCount(); got != 1 {
		t.Errorf("timeoutCount = %d, want 1", got)
	}
	if !g.consumeTimedOut() {
		t.Error("consumeTimedOut = false after a timeout, want true")
	}
	if g.consumeTimedOut() {
		t.Error("consumeTimedOut = true a second time, want the record reset")
	}
}

// A shutdown while waiting is returned, so mirror.Run stops, and is not
// counted as a timeout.
func TestCommitGate_CancelIsReturned(t *testing.T) {
	g := &commitGate{applied: NewWatermark(numericCompare), timeout: 5 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := awaitAsync(g, ctx, gateEvent(event.SmCreated), "7")
	time.Sleep(gateWindow)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("await = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("await did not return after cancel")
	}
	if g.timeoutCount() != 0 || g.consumeTimedOut() {
		t.Error("a cancelled wait must not count as a timeout")
	}
}

// confirmRouted advances the routed watermark; without one it does nothing.
func TestCommitGate_ConfirmRouted(t *testing.T) {
	routed := NewWatermark(numericCompare)
	g := &commitGate{routed: routed}
	g.confirmRouted("9")
	if err := routed.Await(context.Background(), "9", gateWindow); err != nil {
		t.Fatalf("routed.Await(9) = %v, want nil after confirmRouted", err)
	}
	(&commitGate{}).confirmRouted("9") // must not panic
}

// The router wires its exported configuration into the gate: Barrier,
// BarrierTimeout, Routed, and holding element events only in the observable
// perspective.
func TestRouterSetupWiresGate(t *testing.T) {
	applied, routed := NewWatermark(numericCompare), NewWatermark(numericCompare)
	cases := []struct {
		name        string
		r           *BasicEventElementRouter
		wantElement bool
	}{
		{"change", &BasicEventElementRouter{Barrier: applied, BarrierTimeout: time.Second, Routed: routed}, false},
		{"explicit change", &BasicEventElementRouter{Barrier: applied, Perspective: PerspectiveChange}, false},
		{"observable", &BasicEventElementRouter{Barrier: applied, Perspective: PerspectiveObservable}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.r.setup()
			if tc.r.gate.applied != applied {
				t.Error("gate.applied is not Barrier")
			}
			if tc.r.gate.holdElementEvents != tc.wantElement {
				t.Errorf("holdElementEvents = %v, want %v", tc.r.gate.holdElementEvents, tc.wantElement)
			}
		})
	}
	r := cases[0].r
	if r.gate.timeout != time.Second || r.gate.routed != routed || r.gate.log == nil {
		t.Errorf("gate = timeout %v, routed %p, log %v; want the router's BarrierTimeout, Routed and a logger", r.gate.timeout, r.gate.routed, r.gate.log)
	}
}
