package route

import (
	"reflect"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// aasd115Submodel holds BasicEventElements at every position AASd-115 must
// tell apart. Only a first-level child of a SubmodelElementList without a
// semanticId of its own takes the list's semanticIdListElement:
//
//   - Hooks[0]: list item without semanticId -> inherits urn:sem:hooks
//   - Hooks[1]: list item with its own semanticId -> keeps it, also when it
//     differs from the list's (an AASd-107 violation, so own-wins is pinned)
//   - Wrapped[0].Inner: BEE inside a collection that is the list item -> no
//     inheritance (not first level)
//   - Outer[0][0]: item of an inner list without semanticIdListElement,
//     inside an outer list that has one -> no inheritance (the outer value
//     applies to the inner list, not to its items)
//   - Plain: top-level BEE without semanticId -> none
func aasd115Submodel(observed aastypes.IReference) aastypes.ISubmodel {
	withSem := func(bee *aastypes.BasicEventElement, iri string) *aastypes.BasicEventElement {
		bee.SetSemanticID(globalRef(iri))
		return bee
	}
	list := func(idShort *string, typ aastypes.AASSubmodelElements, sem string, items ...aastypes.ISubmodelElement) *aastypes.SubmodelElementList {
		l := aastypes.NewSubmodelElementList(typ)
		l.SetIDShort(idShort)
		if sem != "" {
			l.SetSemanticIDListElement(globalRef(sem))
		}
		l.SetValue(items)
		return l
	}
	inner := newBEE(observed)
	inner.SetIDShort(strptr("Inner"))
	wrapper := aastypes.NewSubmodelElementCollection()
	wrapper.SetValue([]aastypes.ISubmodelElement{inner})
	plain := newBEE(observed)
	plain.SetIDShort(strptr("Plain"))

	return submodelOf("urn:sm:1",
		list(strptr("Hooks"), aastypes.AASSubmodelElementsBasicEventElement, "urn:sem:hooks",
			newBEE(observed), withSem(newBEE(observed), "urn:sem:own")),
		list(strptr("Wrapped"), aastypes.AASSubmodelElementsSubmodelElementCollection, "urn:sem:wrapped", wrapper),
		list(strptr("Outer"), aastypes.AASSubmodelElementsSubmodelElementList, "urn:sem:outer",
			list(nil, aastypes.AASSubmodelElementsBasicEventElement, "", newBEE(observed))),
		plain,
	)
}

func TestDiscoverFromSubmodel_AASd115ListItemSemanticID(t *testing.T) {
	observed := modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"))
	got := map[string]map[string]any{}
	for _, d := range DiscoverFromSubmodel(aasd115Submodel(observed)) {
		got[d.EventElementIDShortPath] = d.SemanticID
	}
	want := map[string]map[string]any{
		"Hooks[0]":         semRefMap("urn:sem:hooks"),
		"Hooks[1]":         semRefMap("urn:sem:own"),
		"Wrapped[0].Inner": nil,
		"Outer[0][0]":      nil,
		"Plain":            nil,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("semanticIds by path:\n got  %v\n want %v", got, want)
	}
}

// The two consequences issue #263 names, end to end through the router: a
// BEE list whose semanticIdListElement is a change-type IRI restricts its
// items to that kind, and their events carry it as sourceSemanticId.
func TestRouter_ListItemBEEInheritsChangeTypeRestriction(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "Prop_A"),
	)
	item := newBEE(observed)
	item.SetMessageTopic(strptr("on-update"))
	hooks := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsBasicEventElement)
	hooks.SetIDShort(strptr("Hooks"))
	hooks.SetSemanticIDListElement(globalRef(DiscussionPaperEventUpdate))
	hooks.SetValue([]aastypes.ISubmodelElement{item})
	sm := submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"), hooks)

	regs := DiscoverFromSubmodel(sm)
	if len(regs) != 1 {
		t.Fatalf("discovered %d BEEs, want 1", len(regs))
	}
	r := &BasicEventElementRouter{Index: indexWith(regs...)}

	for _, typ := range []event.SubmodelEventType{event.SmeCreated, event.SmeDeleted} {
		if out := routeDests(t, r, smeEventOfType(typ, "urn:sm:1", "Prop_A")); len(out) != 0 {
			t.Errorf("%v delivered %v, want nothing (the item is restricted to update)", typ, routedTopics(out))
		}
	}
	out := routeDests(t, r, smeEventOfType(event.SmeUpdated, "urn:sm:1", "Prop_A"))
	if len(out) != 1 || out[0].Topic != "on-update" {
		t.Fatalf("SmeUpdated delivered %v, want one event to on-update", routedTopics(out))
	}
	if got := refMap(out[0].Envelope.SourceSemanticID); !reflect.DeepEqual(got, semRefMap(DiscussionPaperEventUpdate)) {
		t.Errorf("sourceSemanticId = %v, want the list's semanticIdListElement", got)
	}
}
