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
	listItem := newBEE(nil) // list items carry no idShort (AASd-120)
	hooks := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsBasicEventElement)
	hooks.SetIDShort(str("Hooks"))
	hooks.SetValue([]aastypes.ISubmodelElement{listItem})
	events := aastypes.NewSubmodelElementCollection()
	events.SetIDShort(str("Events"))
	events.SetValue([]aastypes.ISubmodelElement{top, hooks})

	// An Entity statement is discovered on both paths, a BEE in an Operation
	// variable on neither.
	ent := aastypes.NewEntity()
	ent.SetIDShort(str("Ent"))
	ent.SetStatements([]aastypes.ISubmodelElement{newBEE(str("InEntity"))})
	op := aastypes.NewOperation()
	op.SetIDShort(str("Op"))
	op.SetInputVariables([]aastypes.IOperationVariable{aastypes.NewOperationVariable(newBEE(str("InOp")))})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{events, ent, op})

	stream := route.DiscoverFromSubmodel(sm)

	doc, err := jsonization.ToJsonable(sm)
	if err != nil {
		t.Fatalf("jsonize: %v", err)
	}
	var scan []scn.DiscoveredEventElement
	walkBasicEventElements(doc["submodelElements"], "", nil, func(path string, keys []aasref.Key, elem map[string]any) {
		d := elementToDiscovered("urn:sm:1", elem)
		d.EventElementIDShortPath = path
		d.EventElementKeys = keys
		scan = append(scan, d)
	})

	if len(stream) != 3 || len(scan) != 3 {
		t.Fatalf("discovered %d (stream) / %d (scan) BEEs, want 3 each", len(stream), len(scan))
	}
	for i := range stream {
		if !reflect.DeepEqual(scan[i], stream[i]) {
			t.Errorf("BEE %d differs:\n scan   = %+v\n stream = %+v", i, scan[i], stream[i])
		}
	}
}
