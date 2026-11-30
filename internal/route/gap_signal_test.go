package route

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// activeBEE returns an active output BasicEventElement named idShort that
// observes the entity the single key names.
func activeBEE(idShort string, observed aastypes.IKey) aastypes.IBasicEventElement {
	bee := aastypes.NewBasicEventElement(modelRef(observed), aastypes.DirectionOutput, aastypes.StateOfEventOn)
	bee.SetIDShort(strptr(idShort))
	return bee
}

func submodelWith(id string, elems ...aastypes.ISubmodelElement) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel(id)
	sm.SetSubmodelElements(elems)
	return sm
}

// The registration-gap signal (warning and DroppedAfterBarrierCount) counts a
// BEE of the updated submodel only if the index would file it under that very
// submodel. A BEE in A that observes another submodel, an AAS or a
// ConceptDescription is filed under its target, so an unobserved update of A
// is ordinary traffic, not a gap.
func TestRoute_ForeignObservingBEEIsNotARegistrationGap(t *testing.T) {
	for _, tc := range []struct {
		name     string
		observed aastypes.IKey
	}{
		{"another submodel", aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:B")},
		{"an AAS", aastypes.NewKey(aastypes.KeyTypesAssetAdministrationShell, "urn:aas:1")},
		{"a ConceptDescription", aastypes.NewKey(aastypes.KeyTypesConceptDescription, "urn:cd:1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			smA := submodelWith("urn:sm:A", activeBEE("Evt", tc.observed))
			regs := DiscoverFromSubmodel(smA)
			if len(regs) != 1 || regs[0].ObservedTargetID == "urn:sm:A" {
				t.Fatalf("fixture: registrations = %+v, want one observing a foreign target", regs)
			}
			r := &BasicEventElementRouter{Index: indexWith(regs...)}
			for _, typ := range []event.SubmodelEventType{event.SmCreated, event.SmUpdated, event.SmUpdated} {
				if out := routeDests(t, r, &event.SubmodelEvent{Type: typ, SubmodelID: "urn:sm:A", Submodel: smA}); len(out) != 0 {
					t.Errorf("%v of A: Route = %v, want drop (nobody observes A)", typ, out)
				}
			}
			if got := r.DroppedAfterBarrierCount(); got != 0 {
				t.Errorf("DroppedAfterBarrierCount = %d, want 0", got)
			}
		})
	}

	// The registration still works for the submodel it observes.
	smA := submodelWith("urn:sm:A", activeBEE("Evt", aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:B")))
	r := &BasicEventElementRouter{Index: indexWith(DiscoverFromSubmodel(smA)...)}
	if out := routeDests(t, r, &event.SubmodelEvent{Type: event.SmUpdated, SubmodelID: "urn:sm:B", Submodel: aastypes.NewSubmodel("urn:sm:B")}); len(out) != 1 {
		t.Errorf("update of B: Route = %v, want one event for A's BEE", out)
	}
}

// A self-observing BEE the index missed is still a gap, also when the same
// document holds a BEE observing another submodel (which the index has).
func TestRoute_MissedSelfObservingBEEBesideForeignOneIsAGap(t *testing.T) {
	foreign := activeBEE("Foreign", aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:B"))
	self := activeBEE("Self", aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:A"))
	smA := submodelWith("urn:sm:A", foreign, self)

	// The index holds only the foreign registration: the self-observing one
	// was missed.
	var foreignRegs []scanner.DiscoveredEventElement
	for _, d := range DiscoverFromSubmodel(smA) {
		if d.ObservedTargetID == "urn:sm:B" {
			foreignRegs = append(foreignRegs, d)
		}
	}
	if len(foreignRegs) != 1 {
		t.Fatalf("fixture: %d foreign registrations, want 1", len(foreignRegs))
	}
	r := &BasicEventElementRouter{Index: indexWith(foreignRegs...)}

	if out := routeDests(t, r, &event.SubmodelEvent{Type: event.SmUpdated, SubmodelID: "urn:sm:A", Submodel: smA}); len(out) != 0 {
		t.Errorf("Route = %v, want drop", out)
	}
	if got := r.DroppedAfterBarrierCount(); got != 1 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 1 for the missed self-observing BEE", got)
	}
}

// A BEE whose observed reference the index cannot file (here: it starts with
// a SubmodelElement key, which no ModelReference may) is a misconfiguration
// nothing else reports. It stays visible as a gap at the submodel holding it.
func TestRoute_UnfileableObservedReferenceStaysVisible(t *testing.T) {
	smA := submodelWith("urn:sm:A", activeBEE("Evt", aastypes.NewKey(aastypes.KeyTypesProperty, "Prop")))
	regs := DiscoverFromSubmodel(smA)
	if len(regs) != 1 || regs[0].ObservedKind != "" {
		t.Fatalf("fixture: registrations = %+v, want one with ObservedKind \"\"", regs)
	}
	r := &BasicEventElementRouter{Index: indexWith(regs...)}
	routeDests(t, r, &event.SubmodelEvent{Type: event.SmUpdated, SubmodelID: "urn:sm:A", Submodel: smA})
	if got := r.DroppedAfterBarrierCount(); got != 1 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 1 for the unfileable observed reference", got)
	}
}

// A missed registration observing an element of the submodel itself (a
// reference with a path) counts like one observing the whole submodel.
func TestRoute_MissedSelfObservingElementBEEIsAGap(t *testing.T) {
	bee := aastypes.NewBasicEventElement(modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:A"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "Prop"),
	), aastypes.DirectionOutput, aastypes.StateOfEventOn)
	bee.SetIDShort(strptr("Evt"))
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(strptr("Prop"))
	smA := submodelWith("urn:sm:A", prop, bee)
	regs := DiscoverFromSubmodel(smA)
	if len(regs) != 1 || regs[0].ObservedTargetID != "urn:sm:A" || regs[0].ObservedIDShortPath != "Prop" {
		t.Fatalf("fixture: registrations = %+v, want one observing urn:sm:A/Prop", regs)
	}
	r := &BasicEventElementRouter{Index: NewIndex()} // the registration was missed
	routeDests(t, r, &event.SubmodelEvent{Type: event.SmUpdated, SubmodelID: "urn:sm:A", Submodel: smA})
	if got := r.DroppedAfterBarrierCount(); got != 1 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 1", got)
	}
}
