package route

import (
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// These tests pin two SME-expansion bugs (#246): an update of an unobserved
// element must not reach observers of other elements, and an element new in
// the update is a creation, not an update.

func routeAll(t *testing.T, r *BasicEventElementRouter, evs ...event.Event) []mirror.RoutedEvent {
	t.Helper()
	var last []mirror.RoutedEvent
	for _, ev := range evs {
		last = routeDests(t, r, ev)
	}
	return last
}

// Prop_B changes, only Prop_A is observed: nothing is delivered. Before the
// fix the expansion found no match and fell back to submodel-level routing,
// which sent an SM_UPDATED to the Prop_A observer.
func TestSMEExpansion_UnobservedChangeReachesNoOne(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "Prop_A", "observer-a"))}
	out := routeAll(t, r,
		smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old")),
		smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new")),
	)
	if len(out) != 0 {
		for _, o := range out {
			t.Errorf("delivered %v to %s, want nothing: Prop_A did not change", o.Event.ChangeType(), o.Topic)
		}
	}
}

// The snapshot still moves on after such an update: a later change of
// Prop_A alone is reported as exactly that element, not re-reporting Prop_B.
func TestSMEExpansion_UnobservedChangeStillAdvancesSnapshot(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}
	routeAll(t, r,
		smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old")),
		smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new")),
	)
	out := routeDests(t, r, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "changed", "Prop_B", "new")))
	for _, o := range out {
		sme, _ := o.Event.(*event.SubmodelEvent)
		if sme == nil || sme.Type != event.SmeUpdated || sme.ElementIDShortPath != "Prop_A" {
			t.Errorf("delivered %+v to %s, want only SmeUpdated of Prop_A", o.Event, o.Topic)
		}
	}
	if len(out) != 2 {
		t.Errorf("delivered %d events, want 2 (Prop_A observer and submodel observer)", len(out))
	}
}

// A whole-submodel observer still receives the change of an element nobody
// else observes, as an element event.
func TestSMEExpansion_SubmodelObserverGetsUnobservedElementChange(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	)}
	out := routeAll(t, r,
		smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old")),
		smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new")),
	)
	if len(out) != 1 || out[0].Topic != "submodel-observer" {
		t.Fatalf("delivered %v, want one event to submodel-observer", routedTopics(out))
	}
	if sme, _ := out[0].Event.(*event.SubmodelEvent); sme == nil || sme.Type != event.SmeUpdated || sme.ElementIDShortPath != "Prop_B" {
		t.Errorf("event = %+v, want SmeUpdated of Prop_B", out[0].Event)
	}
}

// An element that is new in the update is reported as SmeCreated, as the
// MongoDB pre-image diff does.
func TestSMEExpansion_AddedElementIsCreated(t *testing.T) {
	d := &snapshotDiffer{}
	d.observe(smCreatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"))), "urn:sm:1", true)
	evs, _ := expandOf(d, smUpdatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"), propertyNamed("Prop_New", "n"))), "urn:sm:1")
	if len(evs) != 1 {
		t.Fatalf("expand = %d events, want 1", len(evs))
	}
	if e := evs[0]; e.Type != event.SmeCreated || e.ElementIDShortPath != "Prop_New" || e.Element == nil {
		t.Fatalf("event = %+v, want SmeCreated of Prop_New with its element", e)
	}
}

// A BasicEventElement restricted to create receives the new element, and one
// restricted to update does not.
func TestSMEExpansion_AddedElementReachesCreateOnlyBEE(t *testing.T) {
	onCreate := mkElem("urn:sm:1", "", "on-create")
	onCreate.EventElementIDShortPath = "OnCreate"
	onCreate.SemanticID = semRefMap(DiscussionPaperEventCreate)
	onUpdate := mkElem("urn:sm:1", "", "on-update")
	onUpdate.EventElementIDShortPath = "OnUpdate"
	onUpdate.SemanticID = semRefMap(DiscussionPaperEventUpdate)
	r := &BasicEventElementRouter{Index: indexWith(onCreate, onUpdate)}

	out := routeAll(t, r,
		&event.SubmodelEvent{Type: event.SmCreated, Submodel: submodelOf("urn:sm:1", propertyNamed("Prop_A", "a")), Timestamp: time.Now()},
		smUpdatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"), propertyNamed("Prop_New", "n"))),
	)
	if len(out) != 1 || out[0].Topic != "on-create" {
		t.Fatalf("delivered %v, want only on-create", routedTopics(out))
	}
}

// Under the observable perspective the added element is translated per
// observable: an observer of the new element sees it created, an observer
// of the whole submodel sees the submodel updated, and an observer of an
// unchanged element sees nothing.
func TestSMEExpansion_AddedElementUnderObservablePerspective(t *testing.T) {
	r := &BasicEventElementRouter{
		Perspective: PerspectiveObservable,
		Index: indexWith(
			mkElem("urn:sm:1", "Prop_New", "new-observer"),
			mkElem("urn:sm:1", "", "submodel-observer"),
			mkElem("urn:sm:1", "Prop_A", "a-observer"),
		),
	}
	out := routeAll(t, r,
		smCreatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"))),
		smUpdatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"), propertyNamed("Prop_New", "n"))),
	)
	got := map[string]event.SubmodelEventType{}
	for _, o := range out {
		sme, _ := o.Event.(*event.SubmodelEvent)
		if sme == nil {
			t.Fatalf("event on %s is %T, want a SubmodelEvent", o.Topic, o.Event)
		}
		got[o.Topic] = sme.Type
	}
	want := map[string]event.SubmodelEventType{"new-observer": event.SmeCreated, "submodel-observer": event.SmUpdated}
	if len(got) != len(want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
	for topic, typ := range want {
		if got[topic] != typ {
			t.Errorf("%s got %v, want %v", topic, got[topic], typ)
		}
	}
}
