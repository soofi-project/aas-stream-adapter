package route

import (
	"context"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Tests for the hierarchical lifecycle ordering of fan-out events (#116):
// created/updated parent before child (path depth ascending), deleted child
// before parent (descending), across types deleted → created → updated,
// tie-break lexicographic by path.

// routedTopics extracts the topics of routed events in emission order.
func routedTopics(out []mirror.RoutedEvent) []string {
	topics := make([]string, 0, len(out))
	for _, e := range out {
		topics = append(topics, e.Topic)
	}
	return topics
}

// smeChangeAt builds an SME-level event of the given type at path.
func smeChangeAt(typ event.SubmodelEventType, submodelID, path string) *event.SubmodelEvent {
	ev := &event.SubmodelEvent{
		Type:               typ,
		SubmodelID:         submodelID,
		ElementIDShortPath: path,
		Timestamp:          time.Now(),
	}
	if typ != event.SmeDeleted {
		prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
		ev.Element = prop
	}
	return ev
}

// equalStrings compares two string slices.
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Change mode: one created event fanning out to a parent BEE (observing the
// container) and a child BEE (observing an element inside it) emits the
// parent's event first.
func TestOrderingChangeModeCreatedParentBeforeChild(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "C.x", "child"),
		mkElem("urn:sm:1", "C", "parent"),
	)}
	for i := 0; i < 10; i++ {
		out := routeDests(t, r, smeChangeAt(event.SmeCreated, "urn:sm:1", "C"))
		if got := routedTopics(out); !equalStrings(got, []string{"parent", "child"}) {
			t.Fatalf("topics = %v, want [parent child]", got)
		}
	}
}

// Change mode: deleted fan-out emits child before parent.
func TestOrderingChangeModeDeletedChildBeforeParent(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "C", "parent"),
		mkElem("urn:sm:1", "C.x", "child"),
	)}
	for i := 0; i < 10; i++ {
		out := routeDests(t, r, smeChangeAt(event.SmeDeleted, "urn:sm:1", "C"))
		if got := routedTopics(out); !equalStrings(got, []string{"child", "parent"}) {
			t.Fatalf("topics = %v, want [child parent]", got)
		}
	}
}

// smWithContainer builds a submodel with an SMC "C" containing property "x".
func smWithContainer(smID string) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel(smID)
	x := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	x.SetIDShort(strptr("x"))
	c := aastypes.NewSubmodelElementCollection()
	c.SetIDShort(strptr("C"))
	c.SetValue([]aastypes.ISubmodelElement{x})
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{c})
	return sm
}

// Observable mode: an updated fan-out over observables of different depths
// emits depth-ascending: whole submodel, container, element.
func TestOrderingObservableModeUpdatedDepthAscending(t *testing.T) {
	r := &BasicEventElementRouter{
		Perspective: PerspectiveObservable,
		Index: indexWith(
			mkElem("urn:sm:1", "C.x", "element"),
			mkElem("urn:sm:1", "", "submodel"),
			mkElem("urn:sm:1", "C", "container"),
		),
	}
	for i := 0; i < 10; i++ {
		ev := &event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  smWithContainer("urn:sm:1"),
			Timestamp: time.Now(),
		}
		out := routeDests(t, r, ev)
		if got := routedTopics(out); !equalStrings(got, []string{"submodel", "container", "element"}) {
			t.Fatalf("topics = %v, want [submodel container element]", got)
		}
	}
}

// Observable mode: a deleted fan-out emits depth-descending: element,
// container, whole submodel.
func TestOrderingObservableModeDeletedDepthDescending(t *testing.T) {
	r := &BasicEventElementRouter{
		Perspective: PerspectiveObservable,
		Index: indexWith(
			mkElem("urn:sm:1", "", "submodel"),
			mkElem("urn:sm:1", "C", "container"),
			mkElem("urn:sm:1", "C.x", "element"),
		),
	}
	for i := 0; i < 10; i++ {
		ev := &event.SubmodelEvent{
			Type:       event.SmDeleted,
			SubmodelID: "urn:sm:1",
			Timestamp:  time.Now(),
		}
		out := routeDests(t, r, ev)
		if got := routedTopics(out); !equalStrings(got, []string{"element", "container", "submodel"}) {
			t.Fatalf("topics = %v, want [element container submodel]", got)
		}
	}
}

// Mixed-type fan-out (SME expansion): a deleted element is emitted before an
// updated one, even when the updated element sorts first lexicographically.
func TestOrderingMixedTypesDeletedBeforeUpdated(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "obs"),
	)}
	seed := &event.SubmodelEvent{
		Type:      event.SmCreated,
		Submodel:  smWithTwoProperties("urn:sm:1", "B", "old", "Z", "old"),
		Timestamp: time.Now(),
	}
	if _, err := r.Route(context.Background(), seed); err != nil {
		t.Fatalf("seed Route: %v", err)
	}

	// B changes, Z disappears: expansion yields SmeUpdated(B) + SmeDeleted(Z).
	sm := aastypes.NewSubmodel("urn:sm:1")
	b := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	b.SetIDShort(strptr("B"))
	v := "new"
	b.SetValue(&v)
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{b})
	out := routeDests(t, r, &event.SubmodelEvent{
		Type:      event.SmUpdated,
		Submodel:  sm,
		Timestamp: time.Now(),
	})
	if len(out) != 2 {
		t.Fatalf("Route = %d events, want 2", len(out))
	}
	first := out[0].Event.(*event.SubmodelEvent)
	second := out[1].Event.(*event.SubmodelEvent)
	if first.Type != event.SmeDeleted || first.ElementIDShortPath != "Z" {
		t.Errorf("first = %v %q, want SmeDeleted Z", first.Type, first.ElementIDShortPath)
	}
	if second.Type != event.SmeUpdated || second.ElementIDShortPath != "B" {
		t.Errorf("second = %v %q, want SmeUpdated B", second.Type, second.ElementIDShortPath)
	}
}

// Tie-break at equal depth and type: lexicographic by path, deterministic
// across the map-iteration order of the expansion diff.
func TestOrderingTieBreakLexicographicDeterministic(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "obs"),
	)}
	seed := &event.SubmodelEvent{
		Type:      event.SmCreated,
		Submodel:  smWithTwoProperties("urn:sm:1", "B", "old", "A", "old"),
		Timestamp: time.Now(),
	}
	if _, err := r.Route(context.Background(), seed); err != nil {
		t.Fatalf("seed Route: %v", err)
	}

	for i := 0; i < 10; i++ {
		vals := []string{"n1", "n2"}
		upd := &event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  smWithTwoProperties("urn:sm:1", "B", vals[i%2], "A", vals[(i+1)%2]),
			Timestamp: time.Now(),
		}
		out := routeDests(t, r, upd)
		if len(out) != 2 {
			t.Fatalf("Route = %d events, want 2", len(out))
		}
		p0 := out[0].Event.(*event.SubmodelEvent).ElementIDShortPath
		p1 := out[1].Event.(*event.SubmodelEvent).ElementIDShortPath
		if p0 != "A" || p1 != "B" {
			t.Fatalf("paths = [%s %s], want [A B]", p0, p1)
		}
	}
}

// rk builds a routedEvent key for direct sortRoutedEvents tests.
func rk(kind changeKind, path, observedPath, topic string) routedEvent {
	return newRoutedEvent(mirror.RoutedEvent{Topic: topic}, kind, path, observedPath)
}

// AASd-128 bracket segments count as depth of their own: a deleted list entry
// "L[0]" (depth 2) precedes its sibling container "M" (depth 1) bottom-up.
func TestSortRoutedEventsBracketPathDepth(t *testing.T) {
	evs := []routedEvent{
		rk(kindDeleted, "M", "", "m"),
		rk(kindDeleted, "L[0]", "", "l0"),
	}
	sortRoutedEvents(evs)
	if evs[0].path != "L[0]" || evs[1].path != "M" {
		t.Fatalf("order = [%s %s], want [L[0] M]", evs[0].path, evs[1].path)
	}
}

// The tie-break is plain lexicographic (spec: "lexikografisch nach Pfad"), so
// at equal depth "L[10]" sorts before "L[2]" byte-wise — pinned as intended.
func TestSortRoutedEventsBracketLexicographic(t *testing.T) {
	evs := []routedEvent{
		rk(kindUpdated, "L[2]", "", "b"),
		rk(kindUpdated, "L[10]", "", "a"),
	}
	sortRoutedEvents(evs)
	if evs[0].path != "L[10]" || evs[1].path != "L[2]" {
		t.Fatalf("order = [%s %s], want [L[10] L[2]]", evs[0].path, evs[1].path)
	}
}

// Across change types within one fan-out: deleted -> created -> updated.
func TestSortRoutedEventsCrossTypeOrder(t *testing.T) {
	evs := []routedEvent{
		rk(kindUpdated, "A", "", "u"),
		rk(kindCreated, "A", "", "c"),
		rk(kindDeleted, "A", "", "d"),
	}
	sortRoutedEvents(evs)
	got := []changeKind{evs[0].kind, evs[1].kind, evs[2].kind}
	want := []changeKind{kindDeleted, kindCreated, kindUpdated}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("kind order = %v, want %v", got, want)
		}
	}
}

// Identical kind, path, and observed path fall through to the destination
// tie-break: topic, then broker reference.
func TestSortRoutedEventsDestinationTieBreak(t *testing.T) {
	evs := []routedEvent{
		rk(kindUpdated, "A", "A", "t2"),
		rk(kindUpdated, "A", "A", "t1"),
	}
	evs = append(evs, newRoutedEvent(mirror.RoutedEvent{Topic: "t1", BrokerRef: "b0"}, kindUpdated, "A", "A"))
	sortRoutedEvents(evs)
	if evs[0].Topic != "t1" || evs[0].BrokerRef != "" || evs[1].BrokerRef != "b0" || evs[2].Topic != "t2" {
		t.Fatalf("order = [%s/%s %s/%s %s/%s], want [t1/ t1/b0 t2/]",
			evs[0].Topic, evs[0].BrokerRef, evs[1].Topic, evs[1].BrokerRef, evs[2].Topic, evs[2].BrokerRef)
	}
}

// Observable mode, mixed lifecycles from one DB event: a created container
// fans out into created (container, then element inside it) and an updated
// whole-submodel observable — created precedes updated even though the
// submodel observable is the parent-most.
func TestOrderingObservableModeMixedLifecycles(t *testing.T) {
	r := &BasicEventElementRouter{
		Perspective: PerspectiveObservable,
		Index: indexWith(
			mkElem("urn:sm:1", "", "submodel"),
			mkElem("urn:sm:1", "C.x", "element"),
			mkElem("urn:sm:1", "C", "container"),
		),
	}
	x := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	x.SetIDShort(strptr("x"))
	c := aastypes.NewSubmodelElementCollection()
	c.SetIDShort(strptr("C"))
	c.SetValue([]aastypes.ISubmodelElement{x})
	ev := &event.SubmodelEvent{
		Type:               event.SmeCreated,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "C",
		Element:            c,
		Timestamp:          time.Now(),
	}
	for i := 0; i < 10; i++ {
		out := routeDests(t, r, ev)
		if got := routedTopics(out); !equalStrings(got, []string{"container", "element", "submodel"}) {
			t.Fatalf("topics = %v, want [container element submodel]", got)
		}
	}
}
