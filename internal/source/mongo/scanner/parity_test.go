package scanner

import (
	"reflect"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	scn "github.com/soofi-project/aas-stream-adapter/internal/scanner"

	"github.com/soofi-project/aas-stream-adapter/internal/route"
)

// The startup scan (map walk over the stored document) and the live stream
// (route.DiscoverFromSubmodel over the SDK submodel) must describe the same
// BasicEventElement identically: otherwise an event's `source`,
// `sourceSemanticId` or observable-perspective `observableReference` would
// change after the first stream update of the submodel.
func TestScanAndStreamDiscoveryAgree(t *testing.T) {
	str := func(s string) *string { return &s }
	gref := func(iri string) aastypes.IReference {
		return aastypes.NewReference(aastypes.ReferenceTypesExternalReference,
			[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesGlobalReference, iri)})
	}
	observed := aastypes.NewReference(aastypes.ReferenceTypesModelReference, []aastypes.IKey{
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "Data"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "Temp"),
	})
	observed.SetReferredSemanticID(gref("urn:sem:temp"))

	newBEE := func(idShort *string) *aastypes.BasicEventElement {
		bee := aastypes.NewBasicEventElement(observed, aastypes.DirectionOutput, aastypes.StateOfEventOn)
		bee.SetIDShort(idShort)
		bee.SetSemanticID(gref("urn:sem:alarm"))
		bee.SetMessageTopic(str("t"))
		return bee
	}
	top := newBEE(str("OnTop"))
	// A ModelReference broker with URL-valued keys (the "/"-join of its values
	// would be ambiguous) and an ExternalReference broker, so parity covers
	// the canonical broker key on both paths.
	top.SetMessageBroker(aastypes.NewReference(aastypes.ReferenceTypesModelReference, []aastypes.IKey{
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "https://x/sm/infra"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "Kafka"),
	}))
	listItem := newBEE(nil) // list items carry no idShort (AASd-120)
	listItem.SetMessageBroker(gref("urn:broker:global"))
	// AASd-115: an item without a semanticId of its own has the list's.
	inheriting := newBEE(nil)
	inheriting.SetSemanticID(nil)
	// An own semanticId wins, also one that differs from the list's (an
	// AASd-107 violation, kept to pin the precedence).
	own := newBEE(nil)
	own.SetSemanticID(gref("urn:sem:own"))
	hooks := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsBasicEventElement)
	hooks.SetIDShort(str("Hooks"))
	hooks.SetSemanticIDListElement(gref("urn:sem:alarm")) // AASd-107: the item carries this semanticId
	hooks.SetValue([]aastypes.ISubmodelElement{listItem, inheriting, own})
	events := aastypes.NewSubmodelElementCollection()
	events.SetIDShort(str("Events"))
	events.SetValue([]aastypes.ISubmodelElement{top, hooks})

	// An Entity statement is discovered on both paths, a BEE in an Operation
	// variable on neither.
	ent := aastypes.NewEntity()
	ent.SetIDShort(str("Ent"))
	inEntity := newBEE(str("InEntity")) // inactive, so parity covers direction/state
	inEntity.SetDirection(aastypes.DirectionInput)
	inEntity.SetState(aastypes.StateOfEventOff)
	ent.SetStatements([]aastypes.ISubmodelElement{inEntity})
	op := aastypes.NewOperation()
	op.SetIDShort(str("Op"))
	op.SetInputVariables([]aastypes.IOperationVariable{aastypes.NewOperationVariable(newBEE(str("InOp")))})

	// The outer list's semanticIdListElement applies to the inner list, not
	// to the inner list's items (AASd-115 covers first-level children only).
	nested := newBEE(nil)
	nested.SetSemanticID(nil)
	inner := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsBasicEventElement)
	inner.SetValue([]aastypes.ISubmodelElement{nested})
	outer := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsSubmodelElementList)
	outer.SetIDShort(str("Outer"))
	outer.SetSemanticIDListElement(gref("urn:sem:outer"))
	outer.SetValue([]aastypes.ISubmodelElement{inner})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{events, ent, op, outer})

	stream := route.DiscoverFromSubmodel(sm)

	doc, err := jsonization.ToJsonable(sm)
	if err != nil {
		t.Fatalf("jsonize: %v", err)
	}
	var scan []scn.DiscoveredEventElement
	walkBasicEventElements(doc["submodelElements"], "", nil, func(path string, keys []aasref.Key, elem map[string]any, listSemanticID any) {
		d := elementToDiscovered("urn:sm:1", elem, listSemanticID)
		d.EventElementIDShortPath = path
		d.EventElementKeys = keys
		scan = append(scan, d)
	})

	// Pin the discovered set, so a change applied to both walks alike (e.g.
	// descending Operation instead of Entity) cannot pass on agreement alone.
	want := []string{"Events.OnTop", "Events.Hooks[0]", "Events.Hooks[1]", "Events.Hooks[2]", "Ent.InEntity", "Outer[0][0]"}
	for name, ds := range map[string][]scn.DiscoveredEventElement{"stream": stream, "scan": scan} {
		var paths []string
		for _, d := range ds {
			paths = append(paths, d.EventElementIDShortPath)
		}
		if !reflect.DeepEqual(paths, want) {
			t.Fatalf("%s discovered %v, want %v", name, paths, want)
		}
	}
	for i := range stream {
		if !reflect.DeepEqual(scan[i], stream[i]) {
			t.Errorf("BEE %d differs:\n scan   = %+v\n stream = %+v", i, scan[i], stream[i])
		}
	}
	// Agreement on a missing semanticId would pass the comparison above.
	if got, want := scan[2].SemanticID, aasref.ReferenceJSON(gref("urn:sem:alarm")); !reflect.DeepEqual(got, want) {
		t.Errorf("Hooks[1] semanticId %v, want the list's semanticIdListElement %v", got, want)
	}
	if got, want := scan[3].SemanticID, aasref.ReferenceJSON(gref("urn:sem:own")); !reflect.DeepEqual(got, want) {
		t.Errorf("Hooks[2] semanticId %v, want its own %v", got, want)
	}
	if got := scan[5].SemanticID; got != nil {
		t.Errorf("Outer[0][0] semanticId %v, want none (not a first-level child of Outer)", got)
	}
	// Agreement on an empty broker would pass the comparison above.
	wantTop := aasref.ReferenceKey(aasref.ModelReference([]aasref.Key{
		{Type: "Submodel", Value: "https://x/sm/infra"},
		{Type: "SubmodelElementCollection", Value: "Kafka"},
	}))
	if got := scan[0].MessageBroker; wantTop == "" || got != wantTop {
		t.Errorf("OnTop broker %q, want %q", got, wantTop)
	}
	if got, want := scan[1].MessageBroker, aasref.ReferenceKey("urn:broker:global"); got != want {
		t.Errorf("Hooks[0] broker %q, want %q", got, want)
	}
}
