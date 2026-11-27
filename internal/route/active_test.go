package route

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// withMode returns e with the given direction and state.
func withMode(e scanner.DiscoveredEventElement, direction, state string) scanner.DiscoveredEventElement {
	e.Direction, e.State = direction, state
	return e
}

func TestDiscoverFromSubmodel_ReadsDirectionAndState(t *testing.T) {
	obs := modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"))
	out := aastypes.NewBasicEventElement(obs, aastypes.DirectionOutput, aastypes.StateOfEventOn)
	out.SetIDShort(strptr("Out"))
	in := aastypes.NewBasicEventElement(obs, aastypes.DirectionInput, aastypes.StateOfEventOff)
	in.SetIDShort(strptr("In"))
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{out, in})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 2 {
		t.Fatalf("got %d registrations, want 2", len(got))
	}
	if got[0].Direction != "output" || got[0].State != "on" || !got[0].Active() {
		t.Errorf("Out = %q/%q active=%v, want output/on active", got[0].Direction, got[0].State, got[0].Active())
	}
	if got[1].Direction != "input" || got[1].State != "off" || got[1].Active() {
		t.Errorf("In = %q/%q active=%v, want input/off inactive", got[1].Direction, got[1].State, got[1].Active())
	}
}

// An undefined enum value (not producible through jsonization, but possible
// in a hand-built SDK object) yields "" and the registration stays active.
func TestDiscoverFromSubmodel_UndefinedEnumCountsAsActive(t *testing.T) {
	obs := modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"))
	bee := aastypes.NewBasicEventElement(obs, aastypes.Direction(99), aastypes.StateOfEvent(99))
	bee.SetIDShort(strptr("E"))
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 || got[0].Direction != "" || got[0].State != "" || !got[0].Active() {
		t.Fatalf("got %+v, want one active registration with empty direction/state", got)
	}
}

// Inactive registrations are kept for bookkeeping (the submodel is still
// known, Size counts them), but no lookup returns them, for any target kind.
func TestIndex_InactiveRegistrationsAreNotMatchable(t *testing.T) {
	for _, mode := range []struct{ direction, state string }{{"input", "on"}, {"output", "off"}} {
		ix := indexWith(
			withMode(mkElem("urn:sm:1", "Prop", "t-elem"), mode.direction, mode.state),
			withMode(mkElem("urn:sm:1", "", "t-sm"), mode.direction, mode.state),
			withMode(aasElem("urn:sm:1", "urn:aas:1", "t-aas"), mode.direction, mode.state),
			withMode(cdBeeElem("urn:sm:1", "urn:cd:1", "E", "t-cd"), mode.direction, mode.state),
		)
		name := mode.direction + "/" + mode.state
		if got := ix.Lookup("urn:sm:1", "Prop"); len(got) != 0 {
			t.Errorf("%s: Lookup = %v, want none", name, got)
		}
		if got := ix.LookupSubmodel("urn:sm:1"); len(got) != 0 {
			t.Errorf("%s: LookupSubmodel = %v, want none", name, got)
		}
		if got := ix.LookupAAS("urn:aas:1"); len(got) != 0 {
			t.Errorf("%s: LookupAAS = %v, want none", name, got)
		}
		if got := ix.LookupConceptDescription("urn:cd:1"); len(got) != 0 {
			t.Errorf("%s: LookupConceptDescription = %v, want none", name, got)
		}
		if ix.IsObservedSubmodel("urn:sm:1") {
			t.Errorf("%s: IsObservedSubmodel = true, want false", name)
		}
		if !ix.HasSubmodel("urn:sm:1") || ix.Size() != 4 {
			t.Errorf("%s: HasSubmodel=%v Size=%d, want true/4", name, ix.HasSubmodel("urn:sm:1"), ix.Size())
		}
		// Removing a submodel with only inactive registrations leaves no trace.
		ix.RemoveSubmodel("urn:sm:1")
		if ix.Size() != 0 || ix.HasSubmodel("urn:sm:1") {
			t.Errorf("%s: after RemoveSubmodel Size=%d HasSubmodel=%v", name, ix.Size(), ix.HasSubmodel("urn:sm:1"))
		}
	}
}

// An inactive BEE observing the same element as an active one does not
// disturb it, also not when the inactive BEE's submodel is removed.
func TestIndex_InactiveBesideActiveOnSameKey(t *testing.T) {
	active := mkElem("urn:sm:1", "Prop", "t-active")
	inactive := withMode(mkElem("urn:sm:1", "Prop", "t-off"), "output", "off")
	inactive.SubmodelID = "urn:sm:other" // lives elsewhere, observes the same element
	ix := indexWith(active, inactive)

	if got := ix.Lookup("urn:sm:1", "Prop"); len(got) != 1 || got[0].MessageTopic != "t-active" {
		t.Fatalf("Lookup = %v, want only the active registration", got)
	}
	ix.RemoveSubmodel("urn:sm:other")
	if got := ix.Lookup("urn:sm:1", "Prop"); len(got) != 1 || got[0].MessageTopic != "t-active" {
		t.Errorf("after removing the inactive BEE's submodel Lookup = %v, want the active one", got)
	}
}

// Toggling state off -> on -> off through the stream takes effect with the
// next submodel event that re-extracts the BEEs.
func TestIndex_StateToggleTakesEffectOnNextUpdate(t *testing.T) {
	smWith := func(state aastypes.StateOfEvent) aastypes.ISubmodel {
		obs := modelRef(
			aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
			aastypes.NewKey(aastypes.KeyTypesProperty, "Temp"),
		)
		bee := aastypes.NewBasicEventElement(obs, aastypes.DirectionOutput, state)
		bee.SetIDShort(strptr("Evt"))
		prop := aastypes.NewProperty(aastypes.DataTypeDefXSDInt)
		prop.SetIDShort(strptr("Temp"))
		sm := aastypes.NewSubmodel("urn:sm:1")
		sm.SetSubmodelElements([]aastypes.ISubmodelElement{prop, bee})
		return sm
	}
	ix := NewIndex()
	apply := func(typ event.SubmodelEventType, state aastypes.StateOfEvent) {
		ix.Apply(&event.SubmodelEvent{Type: typ, SubmodelID: "urn:sm:1", Submodel: smWith(state)})
	}
	matches := func() int { return len(ix.Lookup("urn:sm:1", "Temp")) }

	apply(event.SmCreated, aastypes.StateOfEventOff)
	if n := matches(); n != 0 {
		t.Fatalf("state=off: %d matches, want 0", n)
	}
	apply(event.SmUpdated, aastypes.StateOfEventOn)
	if n := matches(); n != 1 {
		t.Fatalf("state=on: %d matches, want 1", n)
	}
	apply(event.SmUpdated, aastypes.StateOfEventOff)
	if n := matches(); n != 0 {
		t.Fatalf("state=off again: %d matches, want 0", n)
	}
}

// No router emits for an inactive BEE, in either perspective and for every
// entity kind, while an active BEE on the same target still does.
func TestRoute_InactiveBEEEmitsNothing(t *testing.T) {
	for _, p := range []Perspective{PerspectiveChange, PerspectiveObservable} {
		off := withMode(beeElem("urn:sm:1", "Prop", "Off", "t-off"), "output", "off")
		in := withMode(beeElem("urn:sm:1", "Prop", "In", "t-in"), "input", "on")
		on := beeElem("urn:sm:1", "Prop", "On", "t-on")
		r := &BasicEventElementRouter{Index: indexWith(off, in, on), Perspective: p}
		for _, ev := range []event.Event{smeEventWithPath("urn:sm:1", "Prop"), smEvent("urn:sm:1")} {
			out := routeDests(t, r, ev)
			if len(out) != 1 || out[0].Topic != "t-on" {
				t.Errorf("perspective %v, %v: Route = %v, want only t-on", p, ev.ChangeType(), out)
			}
		}
	}

	aasOff := withMode(aasBeeElem("urn:sm:A", "urn:aas:1", "Evt", "aas/topic"), "output", "off")
	if out := routeDests(t, &AasRouter{Index: indexWith(aasOff)}, aasEv("urn:aas:1", event.AasUpdated)); len(out) != 0 {
		t.Errorf("AAS router: Route = %v, want none", out)
	}
	cdIn := withMode(cdBeeElem("urn:sm:A", "urn:cd:1", "Evt", "cd/topic"), "input", "on")
	if out := routeDests(t, &ConceptDescriptionRouter{Index: indexWith(cdIn)}, cdEv("urn:cd:1", event.CdUpdated)); len(out) != 0 {
		t.Errorf("CD router: Route = %v, want none", out)
	}
}

// A submodel whose only BEEs are inactive is ordinary traffic, not a
// registration gap: the index rightly holds nothing matchable for it, so a
// create/update must neither count in DroppedAfterBarrierCount nor warn.
// An active BEE the index missed is still counted.
func TestRoute_InactiveOnlySubmodelIsNotABarrierGap(t *testing.T) {
	smWith := func(id string, direction aastypes.Direction, state aastypes.StateOfEvent) aastypes.ISubmodel {
		bee := aastypes.NewBasicEventElement(
			modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, id)), direction, state)
		bee.SetIDShort(strptr("Evt"))
		sm := aastypes.NewSubmodel(id)
		sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})
		return sm
	}
	r := &BasicEventElementRouter{Index: NewIndex()}
	for _, ev := range []*event.SubmodelEvent{
		{Type: event.SmCreated, SubmodelID: "urn:sm:in", Submodel: smWith("urn:sm:in", aastypes.DirectionInput, aastypes.StateOfEventOn)},
		{Type: event.SmUpdated, SubmodelID: "urn:sm:off", Submodel: smWith("urn:sm:off", aastypes.DirectionOutput, aastypes.StateOfEventOff)},
	} {
		if out := routeDests(t, r, ev); len(out) != 0 {
			t.Errorf("%s: Route = %v, want drop", ev.SubmodelID, out)
		}
	}
	if got := r.DroppedAfterBarrierCount(); got != 0 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 0 for inactive-only submodels", got)
	}

	gap := &event.SubmodelEvent{Type: event.SmUpdated, SubmodelID: "urn:sm:on",
		Submodel: smWith("urn:sm:on", aastypes.DirectionOutput, aastypes.StateOfEventOn)}
	routeDests(t, r, gap)
	if got := r.DroppedAfterBarrierCount(); got != 1 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 1 for the active BEE the index missed", got)
	}
}
