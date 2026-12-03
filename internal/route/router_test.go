package route

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// smEvent builds an SM-level event whose submodel id comes from the Submodel
// document (the mongo mapping never populates SubmodelID for SM events).
func smEvent(submodelID string) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:      event.SmUpdated,
		Submodel:  aastypes.NewSubmodel(submodelID),
		Timestamp: time.Now(),
	}
}

// smeEvent builds an SME-level event carrying the parent submodel id in the
// SubmodelID field.
func smeEvent(submodelID string) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:               event.SmeDeleted,
		SubmodelID:         submodelID,
		ElementIDShortPath: "Prop_A",
		Timestamp:          time.Now(),
	}
}

// smeEventOfType builds an SME-level event of the given type, parent submodel
// id and path.
func smeEventOfType(typ event.SubmodelEventType, submodelID, path string) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:               typ,
		SubmodelID:         submodelID,
		ElementIDShortPath: path,
		Timestamp:          time.Now(),
	}
}

func indexWith(elems ...scanner.DiscoveredEventElement) *Index {
	ix := NewIndex()
	ix.ReplaceAll(elems)
	return ix
}

func routeDests(t *testing.T, r mirror.Router, ev event.Event) []mirror.RoutedEvent {
	t.Helper()
	out, err := r.Route(context.Background(), ev)
	if err != nil {
		t.Fatalf("Route error: %v", err)
	}
	return out
}

func TestRouteMatchCarriesTopicAndBrokerRef(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(scanner.DiscoveredEventElement{
		SubmodelID:       "urn:sm:1",
		ObservedTargetID: "urn:sm:1",
		ObservedKind:     "Submodel",
		MessageTopic:     "bee/topic",
		MessageBroker:    "urn:broker:1",
	})}

	ev := smEvent("urn:sm:1")
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is not the observed event")
	}
	if out[0].Topic != "bee/topic" || out[0].BrokerRef != "urn:broker:1" {
		t.Errorf("destination = %q/%q, want bee/topic/urn:broker:1", out[0].Topic, out[0].BrokerRef)
	}
}

func TestRouteNoRegistrationDrops(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:other", "", "t1"))}
	if out := routeDests(t, r, smEvent("urn:sm:1")); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
}

// Ordinary unsubscribed traffic (most submodels in a real deployment carry no
// BasicEventElement at all) must stay Debug-only and must NOT count towards
// DroppedAfterBarrierCount — that counter is reserved for the bug signature
// this fix targets (a submodel that DOES declare a BEE the Index still
// missed). Without this distinction every unsubscribed submodel's updates
// would Warn on every change.
func TestRouteNoBEEInSubmodel_IsOrdinaryTrafficNotABarrierGap(t *testing.T) {
	r := &BasicEventElementRouter{Index: NewIndex()}
	// smEvent builds an SmUpdated whose Submodel document has no elements at
	// all — no BasicEventElement declared, so the Index having nothing for
	// it is expected, not a gap.
	if out := routeDests(t, r, smEvent("urn:sm:no-bee")); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
	if got := r.DroppedAfterBarrierCount(); got != 0 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 0 (submodel declares no BEE)", got)
	}
}

// A create/update whose submodel DOES declare a BasicEventElement, but the
// Index still has zero registrations for it, is the bug signature this fix
// targets (a real gap, a misconfiguration, or — with no Barrier configured —
// the race this fix closes) and must be counted.
func TestRouteBEEInSubmodelButIndexEmpty_CountsAsBarrierGap(t *testing.T) {
	r := &BasicEventElementRouter{Index: NewIndex()}
	// submodelWithBEE's submodel DOES declare a BasicEventElement, but this
	// router's Index was never told about it (simulating the Maintainer not
	// having applied the registration yet).
	ev := &event.SubmodelEvent{
		Type:     event.SmCreated,
		Submodel: submodelWithBEE("urn:sm:gap", "Prop_A", "t1"),
	}
	if out := routeDests(t, r, ev); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
	if got := r.DroppedAfterBarrierCount(); got != 1 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 1 (submodel declares a BEE the Index missed)", got)
	}
}

// In the change perspective an SME-level event of an unmarked commit is not
// held: Await returns at once although the watermark never reaches the
// commit. Only a commit marked as changing registrations is held (see
// gate.go and registration_marker_test.go).
func TestAwait_SmeEvent_NotHeld_ChangePerspective(t *testing.T) {
	for _, typ := range []event.SubmodelEventType{event.SmeCreated, event.SmeUpdated, event.SmeDeleted} {
		t.Run(typ.String(), func(t *testing.T) {
			r := &BasicEventElementRouter{
				Index:          NewIndex(),
				Barrier:        NewWatermark(numericCompare), // never advanced
				BarrierTimeout: time.Second,
			}
			done := make(chan error, 1)
			go func() {
				done <- r.Await(context.Background(), mirror.StreamItem{Event: smeEventOfType(typ, "urn:sm:1", "Prop_A"), CommitID: "99"})
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Await = %v, want nil", err)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("Await blocked on an SME event in the change perspective")
			}
			if got := r.BarrierTimeoutCount(); got != 0 {
				t.Errorf("BarrierTimeoutCount = %d, want 0 (Await must not have waited at all)", got)
			}
		})
	}
}

// In the observable perspective an SME-level event is held until the
// Maintainer applied its commit, and proceeds after the timeout.
func TestAwait_SmeEvent_Held_ObservablePerspective(t *testing.T) {
	for _, typ := range []event.SubmodelEventType{event.SmeCreated, event.SmeUpdated, event.SmeDeleted} {
		t.Run(typ.String(), func(t *testing.T) {
			watermark := NewWatermark(numericCompare)
			r := &BasicEventElementRouter{Index: NewIndex(), Perspective: PerspectiveObservable, Barrier: watermark}
			done := make(chan error, 1)
			go func() {
				done <- r.Await(context.Background(), mirror.StreamItem{Event: smeEventOfType(typ, "urn:sm:1", "Prop_A"), CommitID: "99"})
			}()
			select {
			case err := <-done:
				t.Fatalf("Await returned early (%v) before the watermark advanced", err)
			case <-time.After(50 * time.Millisecond):
			}
			watermark.Advance("99")
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("Await = %v, want nil once the watermark advances", err)
				}
			case <-time.After(time.Second):
				t.Fatal("Await did not unblock after the watermark advanced")
			}
		})
	}

	r := &BasicEventElementRouter{
		Index: NewIndex(), Perspective: PerspectiveObservable,
		Barrier: NewWatermark(numericCompare), BarrierTimeout: 20 * time.Millisecond,
	}
	if err := r.Await(context.Background(), mirror.StreamItem{Event: smeEventOfType(event.SmeUpdated, "urn:sm:1", "Prop_A"), CommitID: "99"}); err != nil {
		t.Fatalf("Await = %v, want nil (proceed on timeout)", err)
	}
	if got := r.BarrierTimeoutCount(); got != 1 {
		t.Errorf("BarrierTimeoutCount = %d, want 1", got)
	}
}

// The race the observable perspective's element hold closes: commit 1 writes
// a BasicEventElement into an existing submodel (the pipeline sees an element
// event, the Maintainer a whole-submodel update), commit 2 changes the
// element it observes. The pipeline reaches commit 2 before the Maintainer
// applied commit 1. Held until the Maintainer applied commit 2, the change is
// routed to the new registration instead of being dropped.
func TestRoute_ObservableMode_ElementEventWaitsForRegistrationFromElementWrite(t *testing.T) {
	applied := NewWatermark(numericCompare)
	r := &BasicEventElementRouter{Index: NewIndex(), Perspective: PerspectiveObservable, Barrier: applied}
	sm := postImageOf(valuedProp("Temp", "21"))
	ev := &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Temp",
		Element: sm.SubmodelElements()[0], Submodel: sm, Timestamp: time.Now()}

	routed := make(chan []mirror.RoutedEvent, 1)
	go func() {
		if err := r.Await(context.Background(), mirror.StreamItem{Event: ev, CommitID: "2"}); err != nil {
			t.Errorf("Await: %v", err)
		}
		out, err := r.Route(context.Background(), ev)
		if err != nil {
			t.Errorf("Route: %v", err)
		}
		routed <- out
	}()
	select {
	case out := <-routed:
		t.Fatalf("routed %v before the Maintainer applied the registration", out)
	case <-time.After(50 * time.Millisecond):
	}
	// The Maintainer applies commit 1 (the new BEE) and commit 2.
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
}

// A BasicEventElementRouter with Routed set forwards ConfirmRouted calls to
// the Watermark, so the route index Maintainer's deferred delete removal
// (which awaits this same Watermark) is released once the pipeline has
// finished with the commit — closing the delete direction of the
// Maintainer/Pipeline race.
func TestConfirmRouted_AdvancesRoutedWatermark(t *testing.T) {
	watermark := NewWatermark(numericCompare)
	r := &BasicEventElementRouter{Index: NewIndex(), Routed: watermark}

	r.ConfirmRouted("200")

	if err := watermark.Await(context.Background(), "200", 50*time.Millisecond); err != nil {
		t.Errorf("Await(200) after ConfirmRouted = %v, want nil", err)
	}
}

// A nil Routed field must not panic: it means no downstream waiter is
// configured, exactly as a nil Barrier is a no-op for Await.
func TestConfirmRouted_NilRoutedIsNoOp(t *testing.T) {
	r := &BasicEventElementRouter{Index: NewIndex()}
	r.ConfirmRouted("200")
}

// The submodel router drops AAS and ConceptDescription events, even ones a
// registration observes: they belong to AasRouter and
// ConceptDescriptionRouter.
func TestRouteDropsNonSubmodelEvents(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "t1"),
		aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"),
		cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"),
	)}
	for _, ev := range []event.Event{
		&event.AasEvent{Timestamp: time.Now()},
		aasEv("urn:aas:1", event.AasUpdated),
		&event.ConceptDescriptionEvent{Timestamp: time.Now()},
		cdEv("urn:cd:1", event.CdUpdated),
	} {
		if out := routeDests(t, r, ev); len(out) != 0 {
			t.Errorf("%T routed to %v, want drop", ev, out)
		}
	}
}

func TestRouteDedupesIdenticalDestinations(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "same/topic"),
		mkElem("urn:sm:1", "Prop_B", "same/topic"),
	)}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 deduplicated routed event", out)
	}
	if out[0].Topic != "same/topic" {
		t.Errorf("Topic = %q, want same/topic", out[0].Topic)
	}
}

// TestRouteDoesNotCollapseDistinctBEEsSharingIDShortPath covers the dedup-key
// bug: two BEEs in different submodels that happen to share an idShort path
// (a common template-reuse pattern) both observe the same target and publish
// to the same destination. Each is a distinct BEE (identity is (containing
// SubmodelID, path), not path alone) and must produce its own event.
func TestRouteDoesNotCollapseDistinctBEEsSharingIDShortPath(t *testing.T) {
	regA := mkElem("urn:sm:A", "", "same/topic")
	regA.ObservedTargetID = "urn:sm:C"
	regA.EventElementIDShortPath = "Events.MyEvent"

	regB := mkElem("urn:sm:B", "", "same/topic")
	regB.ObservedTargetID = "urn:sm:C"
	regB.EventElementIDShortPath = "Events.MyEvent"

	r := &BasicEventElementRouter{Index: indexWith(regA, regB)}
	out := routeDests(t, r, smEvent("urn:sm:C"))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 routed events (distinct BEEs in urn:sm:A and urn:sm:B), got %d", out, len(out))
	}
}

func TestRouteMultipleDestinationsDeterministicOrder(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "topic/b"),
		mkElem("urn:sm:1", "Prop_B", "topic/a"),
	)}
	// LookupSubmodel iterates a map, so run repeatedly to catch order flaps.
	// Ordering follows the hierarchical fan-out contract: equal type,
	// path, and depth tie-break lexicographically on the observed path —
	// Prop_A (topic/b) before Prop_B (topic/a).
	for i := 0; i < 10; i++ {
		out := routeDests(t, r, smEvent("urn:sm:1"))
		if len(out) != 2 || out[0].Topic != "topic/b" || out[1].Topic != "topic/a" {
			t.Fatalf("Route topics = %v, want deterministic [topic/b topic/a]", out)
		}
	}
}

func TestRouteEmptyMessageTopicKeepsSinkDefault(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", ""))}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 || out[0].Topic != "" {
		t.Fatalf("Route = %v, want 1 event with empty topic (sink default)", out)
	}
}

func TestRouteResolvesSubmodelIDFromEventField(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	out := routeDests(t, r, smeEvent("urn:sm:1"))
	if len(out) != 1 || out[0].Topic != "t1" {
		t.Fatalf("SME event Route = %v, want 1 event with topic t1", out)
	}
}

func TestRouteDropsEventWithoutSubmodelID(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	ev := &event.SubmodelEvent{Type: event.SmUpdated, Timestamp: time.Now()}
	if out := routeDests(t, r, ev); len(out) != 0 {
		t.Errorf("Route = %v, want drop for event without submodel id", out)
	}
}

// countingHandler counts emitted warn records.
type countingHandler struct {
	slog.Handler
	warns *int
}

func (h countingHandler) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Level == slog.LevelWarn {
		*h.warns++
	}
	return nil
}

// All three routers hand KnownBroker to their dispatcher: a broker it knows
// draws no warning, on submodel, AAS and ConceptDescription routing alike.
func TestRoutersPassKnownBrokerToDispatcher(t *testing.T) {
	key := aasref.ReferenceKey("urn:broker:kafka")
	known := func(b string) bool { return b == key }
	smReg := scanner.DiscoveredEventElement{
		SubmodelID: "urn:sm:1", ObservedTargetID: "urn:sm:1", ObservedKind: "Submodel", MessageBroker: key,
	}
	aasReg := aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic")
	aasReg.MessageBroker = key
	cdReg := cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic")
	cdReg.MessageBroker = key

	cases := []struct {
		name string
		mk   func(log *slog.Logger) mirror.Router
		ev   event.Event
	}{
		{"submodel", func(log *slog.Logger) mirror.Router {
			return &BasicEventElementRouter{Index: indexWith(smReg), Log: log, KnownBroker: known}
		}, smEvent("urn:sm:1")},
		{"aas", func(log *slog.Logger) mirror.Router {
			return &AasRouter{Index: indexWith(aasReg), Log: log, KnownBroker: known}
		}, aasEv("urn:aas:1", event.AasUpdated)},
		{"conceptdescription", func(log *slog.Logger) mirror.Router {
			return &ConceptDescriptionRouter{Index: indexWith(cdReg), Log: log, KnownBroker: known}
		}, cdEv("urn:cd:1", event.CdUpdated)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			warns := 0
			r := c.mk(slog.New(countingHandler{Handler: slog.Default().Handler(), warns: &warns}))
			out := routeDests(t, r, c.ev)
			if len(out) != 1 || out[0].BrokerRef != key {
				t.Fatalf("Route = %v, want 1 event with the broker key", out)
			}
			if warns != 0 {
				t.Errorf("emitted %d warnings for a known broker, want 0", warns)
			}
		})
	}
}

func TestRouteWarnsOncePerUnmappedBrokerAndPublishesToDefault(t *testing.T) {
	warns := 0
	r := &BasicEventElementRouter{
		Index: indexWith(scanner.DiscoveredEventElement{
			SubmodelID:       "urn:sm:1",
			ObservedTargetID: "urn:sm:1",
			ObservedKind:     "Submodel",
			MessageBroker:    "urn:broker:unmapped",
		}),
		Log: slog.New(countingHandler{Handler: slog.Default().Handler(), warns: &warns}),
	}
	// Route twice: the unmapped-broker warning is gated to once per reference,
	// and the event is still routed (published to the default sink), not dropped.
	routeDests(t, r, smEvent("urn:sm:1"))
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 || out[0].BrokerRef != "urn:broker:unmapped" {
		t.Fatalf("Route = %v, want 1 event with BrokerRef urn:broker:unmapped", out)
	}
	if warns != 1 {
		t.Errorf("emitted %d warnings across two routes, want 1 (gated per reference)", warns)
	}
}

func TestRouteNilEventDropsWithoutPanic(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	if out := routeDests(t, r, nil); len(out) != 0 {
		t.Errorf("Route(nil) = %v, want drop", out)
	}
	if out := routeDests(t, r, (*event.SubmodelEvent)(nil)); len(out) != 0 {
		t.Errorf("Route(typed-nil) = %v, want drop", out)
	}
}

// smeEventWithPath builds an SME-level event carrying both the parent submodel
// id and the given element path.
func smeEventWithPath(submodelID, path string) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:               event.SmeUpdated,
		SubmodelID:         submodelID,
		ElementIDShortPath: path,
		Timestamp:          time.Now(),
	}
}

func TestRoute_PathAware_SmeExactPathMatch(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "Prop_B", "observer-b"),
	)}
	// SME event at "Prop_A" matches only the "Prop_A" observer.
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 || out[0].Topic != "observer-a" {
		t.Fatalf("Route = %v, want [observer-a]", out)
	}
}

func TestRoute_PathAware_SmeAncestorMatch(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "SMC_1", "container-observer"),
		mkElem("urn:sm:1", "", "submodel-observer"),
		mkElem("urn:sm:2", "SMC_1", "other-submodel"),
	)}
	// SME event at "SMC_1.Property_1" matches the SMC_1 observer and the
	// whole-submodel observer via ancestor expansion.
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "SMC_1.Property_1"))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 routed events", out)
	}
	seen := map[string]bool{}
	for _, e := range out {
		seen[e.Topic] = true
	}
	if !seen["container-observer"] || !seen["submodel-observer"] {
		t.Errorf("Route = %v, want container-observer and submodel-observer", out)
	}
}

func TestRoute_PathAware_SmeDescendantMatch(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "SMC_1.Property_1", "deep-observer"),
		mkElem("urn:sm:1", "SMC_2.Property_1", "sibling-deep-observer"),
	)}
	// SME event at container granularity "SMC_1" (the granularity the sources
	// emit for differential events) matches the deep observer below it
	// via descendant expansion, but not deep observers under other containers.
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "SMC_1"))
	if len(out) != 1 || out[0].Topic != "deep-observer" {
		t.Fatalf("Route = %v, want [deep-observer]", out)
	}
}

func TestRoute_PathAware_SmeNoMatchDrops(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
	)}
	// SME event at "Prop_B" matches nothing because no BEE observes that path.
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_B"))
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop for non-matching path", out)
	}
}

func TestRoute_PathAware_SmEventFallsBackToLookupSubmodel(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "Prop_B", "observer-b"),
		mkElem("urn:sm:2", "Prop_C", "other"),
	)}
	// SM-level event (empty path) falls back to LookupSubmodel and matches
	// ALL registrations for the submodel, regardless of their observed path.
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 (fallback to LookupSubmodel)", out)
	}
	seen := map[string]bool{}
	for _, e := range out {
		seen[e.Topic] = true
	}
	if !seen["observer-a"] || !seen["observer-b"] {
		t.Errorf("Route = %v, want observer-a and observer-b", out)
	}
}

func TestRoute_PathAware_SmeWithSMLIndexMatch(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "SML_1", "list-observer"),
		mkElem("urn:sm:1", "SML_1[0]", "element-observer"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}
	// SME event at "SML_1[0].P" matches element, list, and submodel observers.
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "SML_1[0].P"))
	if len(out) != 3 {
		t.Fatalf("Route = %v, want 3 routed events", len(out))
	}
	seen := map[string]bool{}
	for _, e := range out {
		seen[e.Topic] = true
	}
	if !seen["list-observer"] || !seen["element-observer"] || !seen["submodel-observer"] {
		t.Errorf("Route = %v, want list-observer, element-observer, submodel-observer", out)
	}
}

// smWithTwoProperties builds a submodel containing two properties.
func smWithTwoProperties(smID, propAID, propAVal, propBID, propBVal string) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel(smID)
	propA := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	propA.SetIDShort(strptr(propAID))
	propA.SetValue(&propAVal)
	propB := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	propB.SetIDShort(strptr(propBID))
	propB.SetValue(&propBVal)
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{propA, propB})
	return sm
}

// TestRoute_SMEExpansion_CreatesSmeEvents proves that an SmUpdated with a
// cache hit (previous version from SmCreated) triggers SME expansion and
// routes per-element events.
func TestRoute_SMEExpansion_CreatesSmeEvents(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "Prop_B", "observer-b"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}

	// Seed the cache with an SmCreated.
	created := &event.SubmodelEvent{
		Type:      event.SmCreated,
		Submodel:  smWithTwoProperties("urn:sm:1", "Prop_A", "old", "Prop_B", "old"),
		Timestamp: time.Now(),
	}
	out, err := r.Route(context.Background(), created)
	if err != nil {
		t.Fatalf("Route for create: %v", err)
	}
	// SmCreated should route to all three registrations (LookupSubmodel).
	if len(out) != 3 {
		t.Fatalf("SmCreated routed %d events, want 3", len(out))
	}

	// Update Prop_A's value. This should trigger SME expansion.
	updated := &event.SubmodelEvent{
		Type:      event.SmUpdated,
		Submodel:  smWithTwoProperties("urn:sm:1", "Prop_A", "new", "Prop_B", "old"),
		Timestamp: time.Now(),
	}
	out, err = r.Route(context.Background(), updated)
	if err != nil {
		t.Fatalf("Route for update: %v", err)
	}

	// Only Prop_A changed, so we expect exactly one SmeUpdated event
	// routed to Prop_A's observer AND the submodel-observer (ancestor match).
	if len(out) != 2 {
		t.Fatalf("SmeUpdated routed %d events, want 2 (observer-a + submodel-observer)", len(out))
	}
	seen := map[string]bool{}
	for _, e := range out {
		seen[e.Topic] = true
		smEvent, ok := e.Event.(*event.SubmodelEvent)
		if !ok {
			t.Fatalf("Routed event is not *SubmodelEvent: %T", e.Event)
		}
		if smEvent.Type != event.SmeUpdated {
			t.Errorf("Routed event type = %v, want SmeUpdated", smEvent.Type)
		}
	}
	if !seen["observer-a"] {
		t.Errorf("missing observer-a (Prop_A)")
	}
	if !seen["submodel-observer"] {
		t.Errorf("missing submodel-observer")
	}
	// observer-b (Prop_B) must NOT be included — Prop_B did not change.
	if seen["observer-b"] {
		t.Errorf("observer-b (Prop_B) was incorrectly routed even though Prop_B did not change")
	}
}

// TestRoute_SMEExpansion_NoChangesFallsBack proves that when no elements
// changed, the router falls back to SmUpdated routing.
func TestRoute_SMEExpansion_NoChangesFallsBack(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
	)}

	// Seed cache.
	sm := smWithTwoProperties("urn:sm:1", "Prop_A", "val", "Prop_B", "val")
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: sm,
	})

	// Same content — no expansion.
	out, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: sm,
	})
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	// No SME expansion: SmUpdated still matches via LookupSubmodel.
	if len(out) != 1 {
		t.Fatalf("Routed %d events, want 1 (SmUpdated fallback)", len(out))
	}
	smEvent, ok := out[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("Event type = %T, want *event.SubmodelEvent", out[0].Event)
	}
	if smEvent.Type != event.SmUpdated {
		t.Errorf("Event type = %v, want SmUpdated", smEvent.Type)
	}
}

// TestRoute_SMEExpansion_CacheMissFallsBack proves that the first SmUpdated
// without a cached previous version falls back to SmUpdated routing.
func TestRoute_SMEExpansion_CacheMissFallsBack(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}

	// No cache seeded — first update should fall back to SmUpdated.
	sm := smWithTwoProperties("urn:sm:1", "Prop_A", "val", "Prop_B", "val")
	out, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: sm,
	})
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	// Fallback: SmUpdated matches all registrations via LookupSubmodel.
	if len(out) != 2 {
		t.Fatalf("Routed %d events, want 2 (SmUpdated fallback)", len(out))
	}
	smEvent, ok := out[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("Event type = %T, want *event.SubmodelEvent", out[0].Event)
	}
	if smEvent.Type != event.SmUpdated {
		t.Errorf("Event type = %v, want SmUpdated", smEvent.Type)
	}
}

// TestRoute_SMEExpansion_DeleteEvictsCache proves that an SmDeleted evicts the
// cache, so a subsequent SmUpdated for the same submodel falls back.
func TestRoute_SMEExpansion_DeleteEvictsCache(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
	)}

	// Seed cache with create.
	sm := smWithTwoProperties("urn:sm:1", "Prop_A", "val", "Prop_B", "val")
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: sm,
	})

	// Delete evicts cache.
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmDeleted, Submodel: aastypes.NewSubmodel("urn:sm:1"),
	})

	// After eviction, update falls back (no expansion).
	sm2 := smWithTwoProperties("urn:sm:1", "Prop_A", "new", "Prop_B", "val")
	out, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: sm2,
	})
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("Routed %d events, want 1 (SmUpdated fallback)", len(out))
	}
	if out[0].Event.(*event.SubmodelEvent).Type != event.SmUpdated {
		t.Errorf("Event type = %v, want SmUpdated", out[0].Event.(*event.SubmodelEvent).Type)
	}
}

// TestRoute_SMEExpansion_NativeSmeEventPatchesCache proves that a native
// SME-level event (emitted directly by a source, e.g. the MongoDB pre-image
// expansion) keeps the element-diff cache in sync: a later SmUpdated
// carrying the same element state must not re-report the element as changed.
func TestRoute_SMEExpansion_NativeSmeEventPatchesCache(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}

	// Seed cache with the old state.
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "old", "Prop_B", "old"),
	})

	// A native SmeUpdated for Prop_A (new value) arrives from the source.
	newSm := smWithTwoProperties("urn:sm:1", "Prop_A", "new", "Prop_B", "old")
	_, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type:               event.SmeUpdated,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "Prop_A",
		Element:            newSm.SubmodelElements()[0],
	})
	if err != nil {
		t.Fatalf("Route native SmeUpdated: %v", err)
	}

	// A later SmUpdated with exactly the state the SME event already
	// reported: the cache must have been patched, so no element counts as
	// changed and the router falls back to submodel-granular SmUpdated.
	out, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: newSm,
	})
	if err != nil {
		t.Fatalf("Route SmUpdated: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("Routed %d events, want 2 (SmUpdated fallback via LookupSubmodel)", len(out))
	}
	for _, ro := range out {
		if got := ro.Event.(*event.SubmodelEvent).Type; got != event.SmUpdated {
			t.Errorf("Event type = %v, want SmUpdated (no spurious SME re-report)", got)
		}
	}
}

// TestRoute_SMEExpansion_NativeSmeDeleteEvictsElement proves that a native
// SmeDeleted removes the element from the cached snapshot.
func TestRoute_SMEExpansion_NativeSmeDeleteEvictsElement(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}

	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "v", "Prop_B", "v"),
	})

	// Native SmeDeleted for Prop_A.
	_, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type:               event.SmeDeleted,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "Prop_A",
	})
	if err != nil {
		t.Fatalf("Route native SmeDeleted: %v", err)
	}

	// SmUpdated with only Prop_B left: Prop_A must not be re-reported.
	smAfter := aastypes.NewSubmodel("urn:sm:1")
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(strptr("Prop_B"))
	v := "v"
	prop.SetValue(&v)
	smAfter.SetSubmodelElements([]aastypes.ISubmodelElement{prop})

	out, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: smAfter,
	})
	if err != nil {
		t.Fatalf("Route SmUpdated: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("Routed %d events, want 2 (SmUpdated fallback via LookupSubmodel)", len(out))
	}
	for _, ro := range out {
		if got := ro.Event.(*event.SubmodelEvent).Type; got != event.SmUpdated {
			t.Errorf("Event type = %v, want SmUpdated", got)
		}
	}
}

// TestRoute_SMEExpansion_NativeSmeEventWithListIndexEvictsCache proves that a
// native SME event whose path uses AASd-128 SubmodelElementList bracket
// notation ("SML_1[0]") evicts the whole cached snapshot rather than patching
// a bogus top-level "SML_1[0]" entry — the snapshot is keyed by top-level
// idShort, and "SML_1[0]" is not one.
func TestRoute_SMEExpansion_NativeSmeEventWithListIndexEvictsCache(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}

	_, err := r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "v", "Prop_B", "v"),
	})
	if err != nil {
		t.Fatalf("Route SmCreated: %v", err)
	}
	cached := r.snapshots.has("urn:sm:1")
	if !cached {
		t.Fatalf("snapshot not cached after SmCreated")
	}

	// Native SmeUpdated at a top-level list index.
	_, err = r.Route(context.Background(), &event.SubmodelEvent{
		Type:               event.SmeUpdated,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "SML_1[0]",
		Element:            smWithTwoProperties("urn:sm:1", "Prop_A", "v", "Prop_B", "v").SubmodelElements()[0],
	})
	if err != nil {
		t.Fatalf("Route native SmeUpdated: %v", err)
	}

	cached = r.snapshots.has("urn:sm:1")
	if cached {
		t.Errorf("snapshot still cached after a list-index path event, want evicted")
	}
}

// TestRoute_Cache_UnsubscribedNotPopulated proves that submodel events without
// any registration do not populate the SME-expansion cache, and that a
// later subscription starts caching from the next full-submodel event on.
func TestRoute_Cache_UnsubscribedNotPopulated(t *testing.T) {
	ix := NewIndex()
	r := &BasicEventElementRouter{Index: ix}

	// No registration -> SmCreated must not be cached.
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "old", "Prop_B", "old"),
	})

	// Subscribe afterwards.
	ix.SetSubmodel("urn:sm:1", []scanner.DiscoveredEventElement{mkElem("urn:sm:1", "", "submodel-observer")})

	// First update after subscription: no snapshot exists, so the router must
	// fall back to submodel-granular SmUpdated (restart-degradation contract).
	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "new", "Prop_B", "old"),
	})
	if len(out) != 1 {
		t.Fatalf("Routed %d events, want 1 (SmUpdated fallback)", len(out))
	}
	if got := out[0].Event.(*event.SubmodelEvent).Type; got != event.SmUpdated {
		t.Fatalf("Event type = %v, want SmUpdated (cache must have been empty)", got)
	}

	// Now the submodel is subscribed, so that update was cached: the next
	// change SME-expands.
	out = routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "newer", "Prop_B", "old"),
	})
	if len(out) != 1 {
		t.Fatalf("Routed %d events, want 1 (SME expansion)", len(out))
	}
	if got := out[0].Event.(*event.SubmodelEvent).Type; got != event.SmeUpdated {
		t.Errorf("Event type = %v, want SmeUpdated (caching must have started after subscription)", got)
	}
}

// TestRoute_Cache_LastRegistrationRemovedEvicts proves that removing the last
// registration of a submodel evicts its cached snapshot via the
// OnTargetUnobserved hook, for both SetSubmodel-with-empty-elems and
// RemoveSubmodel.
func TestRoute_Cache_LastRegistrationRemovedEvicts(t *testing.T) {
	unregister := map[string]func(ix *Index){
		"SetSubmodelEmpty": func(ix *Index) { ix.SetSubmodel("urn:sm:1", nil) },
		"RemoveSubmodel":   func(ix *Index) { ix.RemoveSubmodel("urn:sm:1") },
		"ReplaceAll":       func(ix *Index) { ix.ReplaceAll(nil) },
	}
	for name, fn := range unregister {
		t.Run(name, func(t *testing.T) {
			ix := indexWith(mkElem("urn:sm:1", "", "submodel-observer"))
			r := &BasicEventElementRouter{Index: ix}
			ix.SetOnTargetUnobserved(r.EvictSubmodelSnapshot)

			// Seed the cache while subscribed.
			_, _ = r.Route(context.Background(), &event.SubmodelEvent{
				Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "old", "Prop_B", "old"),
			})

			// Last registration disappears -> snapshot must be evicted.
			fn(ix)

			// Re-subscribe and update: without eviction this would SME-expand
			// against the stale snapshot; with eviction it falls back.
			ix.SetSubmodel("urn:sm:1", []scanner.DiscoveredEventElement{mkElem("urn:sm:1", "", "submodel-observer")})
			out := routeDests(t, r, &event.SubmodelEvent{
				Type: event.SmUpdated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "new", "Prop_B", "old"),
			})
			if len(out) != 1 {
				t.Fatalf("Routed %d events, want 1", len(out))
			}
			if got := out[0].Event.(*event.SubmodelEvent).Type; got != event.SmUpdated {
				t.Errorf("Event type = %v, want SmUpdated (snapshot must have been evicted)", got)
			}
		})
	}
}

// The router's Await fails on a timeout for an item the source marked as
// changing registrations (#290), so mirror.Run stops before routing it.
func TestAwait_MarkedItemTimeoutReturnsErrBarrierTimeout(t *testing.T) {
	r := &BasicEventElementRouter{
		Index: NewIndex(), Barrier: NewWatermark(numericCompare), BarrierTimeout: 20 * time.Millisecond,
	}
	err := r.Await(context.Background(), mirror.StreamItem{
		Event: smEvent("urn:sm:1"), CommitID: "99", ChangesRegistrations: true,
	})
	if !errors.Is(err, ErrBarrierTimeout) {
		t.Fatalf("Await = %v, want ErrBarrierTimeout", err)
	}
	for _, want := range []string{"99", "urn:sm:1", "ROUTE_INDEX_BARRIER_TIMEOUT"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}
