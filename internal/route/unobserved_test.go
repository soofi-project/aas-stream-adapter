package route

import (
	"context"
	"sort"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// recordUnobserved wires a recording callback and returns the recorded ids.
func recordUnobserved(ix *Index) *[]string {
	var got []string
	ix.SetOnTargetUnobserved(func(id string) { got = append(got, id) })
	return &got
}

// crossIndex: a BEE in A observes B, a BEE in C observes A.
func crossIndex() *Index {
	return indexWith(
		crossElem("urn:sm:A", "urn:sm:B", "", "a-observes-b"),
		crossElem("urn:sm:C", "urn:sm:A", "", "c-observes-a"),
	)
}

// Removing A's BEE leaves B unobserved and A still observed (by C): the
// callback names B, not A. Same for an emptying SetSubmodel.
func TestOnTargetUnobserved_CrossSubmodel(t *testing.T) {
	for name, remove := range map[string]func(*Index){
		"RemoveSubmodel":   func(ix *Index) { ix.RemoveSubmodel("urn:sm:A") },
		"SetSubmodelEmpty": func(ix *Index) { ix.SetSubmodel("urn:sm:A", nil) },
	} {
		t.Run(name, func(t *testing.T) {
			ix := crossIndex()
			got := recordUnobserved(ix)
			remove(ix)
			if len(*got) != 1 || (*got)[0] != "urn:sm:B" {
				t.Fatalf("unobserved = %v, want [urn:sm:B]", *got)
			}
			if !ix.IsObservedSubmodel("urn:sm:A") {
				t.Errorf("A must still be observed (by C)")
			}
		})
	}
}

// A target an update removes and adds back in the same update is not
// reported.
func TestOnTargetUnobserved_ReAddedInSameUpdate(t *testing.T) {
	ix := crossIndex()
	got := recordUnobserved(ix)
	ix.SetSubmodel("urn:sm:A", []scanner.DiscoveredEventElement{crossElem("urn:sm:A", "urn:sm:B", "Prop", "a-observes-b-prop")})
	if len(*got) != 0 {
		t.Fatalf("unobserved = %v, want none (B is still observed)", *got)
	}
}

// ReplaceAll reports exactly the targets nothing observes any more, not a
// target still observed via another submodel, and not a containing submodel
// that lost its BEE but is still observed.
func TestOnTargetUnobserved_ReplaceAllCrossSubmodel(t *testing.T) {
	ix := indexWith(
		crossElem("urn:sm:A", "urn:sm:B", "", "a-observes-b"),
		crossElem("urn:sm:C", "urn:sm:A", "", "c-observes-a"),
		crossElem("urn:sm:D", "urn:sm:E", "", "d-observes-e"),
	)
	got := recordUnobserved(ix)
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		crossElem("urn:sm:C", "urn:sm:A", "", "c-observes-a"),
		crossElem("urn:sm:F", "urn:sm:E", "", "f-observes-e"),
	})
	sort.Strings(*got)
	if len(*got) != 1 || (*got)[0] != "urn:sm:B" {
		t.Fatalf("unobserved = %v, want [urn:sm:B]", *got)
	}
}

// crossRouter is a router over crossIndex extended by two observers of A's
// elements in C, with the eviction hook wired as cmd/bridge wires it.
func crossRouter() (*BasicEventElementRouter, *Index) {
	ix := indexWith(
		crossElem("urn:sm:A", "urn:sm:B", "", "a-observes-b"),
		crossElem("urn:sm:C", "urn:sm:A", "Prop_A", "c-observes-a-prop-a"),
		crossElem("urn:sm:C", "urn:sm:A", "Prop_B", "c-observes-a-prop-b"),
	)
	r := &BasicEventElementRouter{Index: ix}
	ix.SetOnTargetUnobserved(r.EvictSubmodelSnapshot)
	return r, ix
}

// After A's own BEE is removed, A is still observed (by C), so its snapshot
// stays and the next SmUpdated of A is expanded per element: only the
// observer of the changed element gets an event, not the observer of the
// unchanged one.
func TestRoute_CrossSubmodel_ObservedSnapshotSurvivesRemoval(t *testing.T) {
	r, ix := crossRouter()
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:A", "Prop_A", "old", "Prop_B", "old"),
	})

	ix.SetSubmodel("urn:sm:A", nil) // A's BEE (observing B) removed

	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: smWithTwoProperties("urn:sm:A", "Prop_A", "new", "Prop_B", "old"),
	})
	if len(out) != 1 || out[0].Topic != "c-observes-a-prop-a" {
		var topics []string
		for _, o := range out {
			topics = append(topics, o.Topic)
		}
		t.Fatalf("routed to %v, want only c-observes-a-prop-a", topics)
	}
	if got := out[0].Event.(*event.SubmodelEvent).Type; got == event.SmUpdated {
		t.Errorf("event type = %v, want an element event (expansion, not the submodel-level fallback)", got)
	}
}

// A snapshot of a submodel nobody observes any more is dropped on its next
// SmUpdated with changes, not stored again by the expansion path. The hook is
// deliberately not wired, to leave the snapshot behind.
func TestRoute_UnobservedSnapshotDroppedOnExpansion(t *testing.T) {
	ix := indexWith(crossElem("urn:sm:A", "urn:sm:B", "", "a-observes-b"))
	r := &BasicEventElementRouter{Index: ix}
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:B", "Prop_A", "old", "Prop_B", "old"),
	})
	if !r.snapshots.has("urn:sm:B") {
		t.Fatal("no snapshot of B after its create while observed")
	}

	ix.RemoveSubmodel("urn:sm:A") // B unobserved, eviction hook not wired

	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: smWithTwoProperties("urn:sm:B", "Prop_A", "new", "Prop_B", "old"),
	})
	if len(out) != 0 {
		t.Errorf("routed %d events for an unobserved submodel, want 0", len(out))
	}
	if r.snapshots.has("urn:sm:B") {
		t.Errorf("snapshot of the unobserved submodel B was kept")
	}
}

// A document moving its registration from B to D reports B only.
func TestOnTargetUnobserved_MovedTarget(t *testing.T) {
	ix := indexWith(crossElem("urn:sm:A", "urn:sm:B", "", "a-observes-b"))
	got := recordUnobserved(ix)
	ix.SetSubmodel("urn:sm:A", []scanner.DiscoveredEventElement{crossElem("urn:sm:A", "urn:sm:D", "", "a-observes-d")})
	if len(*got) != 1 || (*got)[0] != "urn:sm:B" {
		t.Fatalf("unobserved = %v, want [urn:sm:B]", *got)
	}
}

// A target the updated document observes only through an inactive
// registration, while another document observes it actively, stays observed.
func TestOnTargetUnobserved_InactiveRegistrationOfObservedTarget(t *testing.T) {
	inactive := crossElem("urn:sm:A", "urn:sm:B", "", "a-observes-b-off")
	inactive.State = scanner.StateOff
	ix := indexWith(inactive, crossElem("urn:sm:C", "urn:sm:B", "", "c-observes-b"))
	got := recordUnobserved(ix)
	ix.RemoveSubmodel("urn:sm:A")
	if len(*got) != 0 {
		t.Fatalf("unobserved = %v, want none (C still observes B)", *got)
	}
	if !ix.IsObservedSubmodel("urn:sm:B") {
		t.Errorf("B must still be observed by C")
	}
}

// Two registrations of one document on the same target report it once.
func TestOnTargetUnobserved_TwoRegistrationsSameTarget(t *testing.T) {
	ix := indexWith(
		crossElem("urn:sm:A", "urn:sm:B", "P1", "a-observes-b-p1"),
		crossElem("urn:sm:A", "urn:sm:B", "P2", "a-observes-b-p2"),
	)
	got := recordUnobserved(ix)
	ix.RemoveSubmodel("urn:sm:A")
	if len(*got) != 1 || (*got)[0] != "urn:sm:B" {
		t.Fatalf("unobserved = %v, want exactly [urn:sm:B]", *got)
	}
}
