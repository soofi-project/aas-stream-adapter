package route

import (
	"reflect"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// newBEE builds a BasicEventElement observing the given reference.
func newBEE(observed aastypes.IReference) *aastypes.BasicEventElement {
	return aastypes.NewBasicEventElement(
		observed,
		aastypes.DirectionOutput,
		aastypes.StateOfEventOn,
	)
}

// modelRef builds a ModelReference from (type, value) key pairs.
func modelRef(keys ...aastypes.IKey) aastypes.IReference {
	return aastypes.NewReference(aastypes.ReferenceTypesModelReference, keys)
}

// globalRef builds an ExternalReference with a single GlobalReference key.
func globalRef(value string) aastypes.IReference {
	return aastypes.NewReference(
		aastypes.ReferenceTypesExternalReference,
		[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesGlobalReference, value)},
	)
}

func strptr(s string) *string { return &s }

func TestDiscoverFromSubmodel_NoBasicEventElements(t *testing.T) {
	sm := aastypes.NewSubmodel("urn:sm:1")
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(strptr("Temperature"))
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{prop})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 0 {
		t.Fatalf("DiscoverFromSubmodel = %v, want empty", got)
	}
}

func TestDiscoverFromSubmodel_TopLevelBEE_AllFields(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "SMC_1"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "Property_1"),
	)
	observed.SetReferredSemanticID(globalRef("urn:sem:observed"))

	bee := newBEE(observed)
	bee.SetIDShort(strptr("TempEvent"))
	bee.SetMessageTopic(strptr("events/temperature"))
	bee.SetMessageBroker(globalRef("urn:broker:mqtt"))
	bee.SetSemanticID(globalRef("urn:sem:observable"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	d := got[0]
	if d.SubmodelID != "urn:sm:1" {
		t.Errorf("SubmodelID = %q, want %q", d.SubmodelID, "urn:sm:1")
	}
	if d.ObservedIDShortPath != "SMC_1.Property_1" {
		t.Errorf("ObservedIDShortPath = %q, want %q", d.ObservedIDShortPath, "SMC_1.Property_1")
	}
	if got := aasref.ExtractReferenceID(d.ObservedSemanticID); got != "urn:sem:observed" {
		t.Errorf("ObservedSemanticID = %v, want %q", d.ObservedSemanticID, "urn:sem:observed")
	}
	wantObserved := []aasref.Key{
		{Type: "Submodel", Value: "urn:sm:1"},
		{Type: "SubmodelElementCollection", Value: "SMC_1"},
		{Type: "Property", Value: "Property_1"},
	}
	if !reflect.DeepEqual(d.ObservedKeys, wantObserved) {
		t.Errorf("ObservedKeys = %v, want %v", d.ObservedKeys, wantObserved)
	}
	if want := []aasref.Key{{Type: "BasicEventElement", Value: "TempEvent"}}; !reflect.DeepEqual(d.EventElementKeys, want) {
		t.Errorf("EventElementKeys = %v, want %v", d.EventElementKeys, want)
	}
	if d.MessageTopic != "events/temperature" {
		t.Errorf("MessageTopic = %q, want %q", d.MessageTopic, "events/temperature")
	}
	if want := aasref.ReferenceKey("urn:broker:mqtt"); d.MessageBroker != want {
		t.Errorf("MessageBroker = %q, want %q", d.MessageBroker, want)
	}
	if got := aasref.ExtractReferenceID(d.SemanticID); got != "urn:sem:observable" {
		t.Errorf("SemanticID = %v, want %q", d.SemanticID, "urn:sem:observable")
	}
}

func TestDiscoverFromSubmodel_NestedBEE(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "Inner"),
	)
	bee := newBEE(observed)
	bee.SetIDShort(strptr("NestedEvent"))

	smc := aastypes.NewSubmodelElementCollection()
	smc.SetIDShort(strptr("Container"))
	smc.SetValue([]aastypes.ISubmodelElement{bee})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{smc})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1 (nested BEE)", len(got))
	}
	if got[0].ObservedIDShortPath != "Inner" {
		t.Errorf("ObservedIDShortPath = %q, want %q", got[0].ObservedIDShortPath, "Inner")
	}
	wantKeys := []aasref.Key{{Type: "SubmodelElementCollection", Value: "Container"}, {Type: "BasicEventElement", Value: "NestedEvent"}}
	if !reflect.DeepEqual(got[0].EventElementKeys, wantKeys) {
		t.Errorf("EventElementKeys = %v, want %v", got[0].EventElementKeys, wantKeys)
	}
}

func TestDiscoverFromSubmodel_MinimalBEE(t *testing.T) {
	// Observed reference with only the Submodel key (observes the whole
	// submodel); no topic, broker, or semantic IDs anywhere.
	observed := modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"))
	bee := newBEE(observed)

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	d := got[0]
	if d.ObservedIDShortPath != "" {
		t.Errorf("ObservedIDShortPath = %q, want empty", d.ObservedIDShortPath)
	}
	if d.ObservedSemanticID != nil {
		t.Errorf("ObservedSemanticID = %v, want nil", d.ObservedSemanticID)
	}
	if d.MessageTopic != "" {
		t.Errorf("MessageTopic = %q, want empty", d.MessageTopic)
	}
	if d.MessageBroker != "" {
		t.Errorf("MessageBroker = %q, want empty", d.MessageBroker)
	}
	if d.SemanticID != nil {
		t.Errorf("SemanticID = %v, want nil", d.SemanticID)
	}
}

func TestDiscoverFromSubmodel_SMLPath(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "0"),
	)
	bee := newBEE(observed)
	bee.SetIDShort(strptr("ListEvent"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].ObservedIDShortPath != "SML_1[0]" {
		t.Errorf("ObservedIDShortPath = %q, want %q", got[0].ObservedIDShortPath, "SML_1[0]")
	}
}

func TestDiscoverFromSubmodel_SMLThenSMCThenProperty(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "0"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
	)
	bee := newBEE(observed)
	bee.SetIDShort(strptr("NestedEvent"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].ObservedIDShortPath != "SML_1[0].P" {
		t.Errorf("ObservedIDShortPath = %q, want %q", got[0].ObservedIDShortPath, "SML_1[0].P")
	}
}

func TestDiscoverFromSubmodel_EntityPath(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesEntity, "Entity_1"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
	)
	bee := newBEE(observed)
	bee.SetIDShort(strptr("EntityEvent"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].ObservedIDShortPath != "Entity_1.P" {
		t.Errorf("ObservedIDShortPath = %q, want %q", got[0].ObservedIDShortPath, "Entity_1.P")
	}
}

func TestDiscoverFromSubmodel_NestedSMLs(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "0"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "1"),
	)
	bee := newBEE(observed)
	bee.SetIDShort(strptr("NestedListEvent"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].ObservedIDShortPath != "SML_1[0][1]" {
		t.Errorf("ObservedIDShortPath = %q, want %q", got[0].ObservedIDShortPath, "SML_1[0][1]")
	}
}

func TestDiscoverFromSubmodel_EntityContainingSML(t *testing.T) {
	observed := modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"),
		aastypes.NewKey(aastypes.KeyTypesEntity, "E_Body"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "0"),
	)
	bee := newBEE(observed)
	bee.SetIDShort(strptr("EntityListEvent"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].ObservedIDShortPath != "E_Body.SML_1[0]" {
		t.Errorf("ObservedIDShortPath = %q, want %q", got[0].ObservedIDShortPath, "E_Body.SML_1[0]")
	}
}

func TestDiscoverFromSubmodel_EventElementPath_TopLevel(t *testing.T) {
	bee := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	bee.SetIDShort(strptr("TempEvent"))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].EventElementIDShortPath != "TempEvent" {
		t.Errorf("EventElementIDShortPath = %q, want %q", got[0].EventElementIDShortPath, "TempEvent")
	}
}

func TestDiscoverFromSubmodel_EventElementPath_NestedSMC(t *testing.T) {
	bee := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	bee.SetIDShort(strptr("NestedEvent"))

	inner := aastypes.NewSubmodelElementCollection()
	inner.SetIDShort(strptr("Inner"))
	inner.SetValue([]aastypes.ISubmodelElement{bee})

	outer := aastypes.NewSubmodelElementCollection()
	outer.SetIDShort(strptr("Outer"))
	outer.SetValue([]aastypes.ISubmodelElement{inner})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{outer})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].EventElementIDShortPath != "Outer.Inner.NestedEvent" {
		t.Errorf("EventElementIDShortPath = %q, want %q", got[0].EventElementIDShortPath, "Outer.Inner.NestedEvent")
	}
}

func TestDiscoverFromSubmodel_EventElementPath_SMLBrackets(t *testing.T) {
	bee := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	bee.SetIDShort(strptr("ListEvent"))

	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(strptr("P"))

	sml := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsSubmodelElement)
	sml.SetIDShort(strptr("SML_1"))
	sml.SetValue([]aastypes.ISubmodelElement{prop, bee})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{sml})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].EventElementIDShortPath != "SML_1[1]" {
		t.Errorf("EventElementIDShortPath = %q, want %q", got[0].EventElementIDShortPath, "SML_1[1]")
	}
}

func TestDiscoverFromSubmodel_EventElementPath_EntityStatements(t *testing.T) {
	bee := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	bee.SetIDShort(strptr("EntityEvent"))

	entity := aastypes.NewEntity()
	entity.SetIDShort(strptr("Entity_1"))
	entityType := aastypes.EntityTypeCoManagedEntity
	entity.SetEntityType(&entityType)
	entity.SetStatements([]aastypes.ISubmodelElement{bee})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{entity})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	if got[0].EventElementIDShortPath != "Entity_1.EntityEvent" {
		t.Errorf("EventElementIDShortPath = %q, want %q", got[0].EventElementIDShortPath, "Entity_1.EntityEvent")
	}
}

// A ModelReference broker (Part 1: it refers to the Submodel, SML, SMC or
// Entity describing the broker) is carried as its canonical reference key,
// the key the scanners derive from the stored JSON.
func TestDiscoverFromSubmodel_ModelReferenceBroker(t *testing.T) {
	observed := modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"))
	bee := newBEE(observed)
	bee.SetMessageBroker(modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "https://x/sm/broker"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "MqttConfig"),
	))

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	want := aasref.ReferenceKey(aasref.ModelReference([]aasref.Key{
		{Type: "Submodel", Value: "https://x/sm/broker"},
		{Type: "SubmodelElementCollection", Value: "MqttConfig"},
	}))
	if want == "" || got[0].MessageBroker != want {
		t.Errorf("MessageBroker = %q, want %q", got[0].MessageBroker, want)
	}
}

func TestObservedTarget(t *testing.T) {
	cases := []struct {
		name string
		ref  aastypes.IReference
		want aasref.ObservedTarget
	}{
		{
			name: "AAS-level reference",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesAssetAdministrationShell, "http://example.com/aas/1"),
			),
			want: aasref.ObservedTarget{
				Kind:     "AssetAdministrationShell",
				TargetID: "http://example.com/aas/1",
				Path:     "",
			},
		},
		{
			name: "Submodel-only reference",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
			),
			want: aasref.ObservedTarget{
				Kind:     "Submodel",
				TargetID: "http://example.com/sm/1",
				Path:     "",
			},
		},
		{
			name: "ConceptDescription-level reference",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesConceptDescription, "http://example.com/cd/1"),
			),
			want: aasref.ObservedTarget{
				Kind:     "ConceptDescription",
				TargetID: "http://example.com/cd/1",
				Path:     "",
			},
		},
		{
			name: "simple property reference",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "P",
			},
		},
		{
			name: "nested SMC path",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "SMC_1"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SMC_1.P",
			},
		},
		{
			name: "SubmodelElementList with index",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "0"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1[0]",
			},
		},
		{
			name: "SML then SMC then property",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "0"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1[0].P",
			},
		},
		{
			name: "Entity with statements",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesEntity, "Entity_1"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "Entity_1.P",
			},
		},
		{
			name: "nested SMLs",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "0"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "1"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1[0][1]",
			},
		},
		{
			name: "Entity containing SML",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesEntity, "E_Body"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "0"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "E_Body.SML_1[0]",
			},
		},
		{
			name: "SML as last key (observe list itself)",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "http://example.com/sm/1"),
				aastypes.NewKey(aastypes.KeyTypesSubmodelElementList, "SML_1"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "http://example.com/sm/1",
				Path:     "SML_1",
			},
		},
		{
			name: "regression: different submodel ID",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:other-submodel"),
				aastypes.NewKey(aastypes.KeyTypesProperty, "P"),
			),
			want: aasref.ObservedTarget{
				Kind:     "SubmodelElement",
				TargetID: "urn:other-submodel",
				Path:     "P",
			},
		},
		{
			name: "empty keys",
			ref:  modelRef(),
			want: aasref.ObservedTarget{},
		},
		{
			name: "nil reference",
			ref:  nil,
			want: aasref.ObservedTarget{},
		},
		{
			name: "unsupported key type (GlobalReference)",
			ref: modelRef(
				aastypes.NewKey(aastypes.KeyTypesGlobalReference, "http://example.com"),
			),
			want: aasref.ObservedTarget{},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := observedTarget(c.ref)
			if got != c.want {
				t.Errorf("observedTarget() = %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestDiscoverFromSubmodel_NilSubmodel(t *testing.T) {
	if got := DiscoverFromSubmodel(nil); got != nil {
		t.Fatalf("DiscoverFromSubmodel(nil) = %v, want nil", got)
	}
}

// A BEE inside an Operation variable is not discovered. No source path finds
// it (PostgreSQL stores Operation variables as JSONB), so the live stream must
// not either, or scan and stream would disagree.
func TestDiscoverFromSubmodel_IgnoresOperationVariables(t *testing.T) {
	inner := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	inner.SetIDShort(strptr("OpBEE"))
	op := aastypes.NewOperation()
	op.SetIDShort(strptr("Op"))
	op.SetInputVariables([]aastypes.IOperationVariable{aastypes.NewOperationVariable(inner)})
	op.SetOutputVariables([]aastypes.IOperationVariable{aastypes.NewOperationVariable(inner)})
	op.SetInoutputVariables([]aastypes.IOperationVariable{aastypes.NewOperationVariable(inner)})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{op})

	if got := DiscoverFromSubmodel(sm); len(got) != 0 {
		t.Fatalf("DiscoverFromSubmodel = %v, want no registrations", got)
	}
}

// Nil elements at any level are skipped without a panic, and their siblings
// keep their positions: a list item's index counts the nil slot, because the
// index is the element's position in the stored array (AASd-128).
func TestDiscoverFromSubmodel_SkipsNilElements(t *testing.T) {
	obs := modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1"))
	top := newBEE(obs)
	top.SetIDShort(strptr("Top"))
	item := newBEE(obs)
	list := aastypes.NewSubmodelElementList(aastypes.AASSubmodelElementsBasicEventElement)
	list.SetIDShort(strptr("L"))
	list.SetValue([]aastypes.ISubmodelElement{nil, item})
	coll := aastypes.NewSubmodelElementCollection()
	coll.SetIDShort(strptr("C"))
	coll.SetValue([]aastypes.ISubmodelElement{nil, list})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{nil, top, coll})

	got := DiscoverFromSubmodel(sm)
	var paths []string
	for _, d := range got {
		paths = append(paths, d.EventElementIDShortPath)
	}
	if want := []string{"Top", "C.L[1]"}; !reflect.DeepEqual(paths, want) {
		t.Fatalf("paths = %v, want %v", paths, want)
	}
	wantKeys := []aasref.Key{
		{Type: "SubmodelElementCollection", Value: "C"},
		{Type: "SubmodelElementList", Value: "L"},
		{Type: "BasicEventElement", Value: "1"},
	}
	if !reflect.DeepEqual(got[1].EventElementKeys, wantKeys) {
		t.Errorf("keys = %v, want %v", got[1].EventElementKeys, wantKeys)
	}
}

// An element without an idShort outside a list (invalid per AASd-117, but
// possible in a stored model) adds no path segment and no key: its children
// are addressed as if it were absent, the same as in the MongoDB walk.
func TestDiscoverFromSubmodel_ContainerWithoutIDShort(t *testing.T) {
	bee := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	bee.SetIDShort(strptr("E"))
	coll := aastypes.NewSubmodelElementCollection()
	coll.SetIDShort(strptr(""))
	coll.SetValue([]aastypes.ISubmodelElement{bee})

	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{coll})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 || got[0].EventElementIDShortPath != "E" {
		t.Fatalf("got %+v, want one registration at path E", got)
	}
	if want := []aasref.Key{{Type: "BasicEventElement", Value: "E"}}; !reflect.DeepEqual(got[0].EventElementKeys, want) {
		t.Errorf("keys = %v, want %v", got[0].EventElementKeys, want)
	}
}

// observedPath skips Submodel keys and keys with an empty value, and resolves
// a list index after every SubmodelElementList key, also for lists in lists.
func TestObservedPath(t *testing.T) {
	k := aastypes.NewKey
	cases := []struct {
		name string
		keys []aastypes.IKey
		want string
	}{
		{"whole submodel", []aastypes.IKey{k(aastypes.KeyTypesSubmodel, "urn:sm:1")}, ""},
		{"empty key value skipped", []aastypes.IKey{
			k(aastypes.KeyTypesSubmodel, "urn:sm:1"),
			k(aastypes.KeyTypesSubmodelElementCollection, ""),
			k(aastypes.KeyTypesProperty, "P"),
		}, "P"},
		{"list in list", []aastypes.IKey{
			k(aastypes.KeyTypesSubmodel, "urn:sm:1"),
			k(aastypes.KeyTypesSubmodelElementList, "Outer"),
			k(aastypes.KeyTypesSubmodelElementList, "0"),
			k(aastypes.KeyTypesProperty, "2"),
		}, "Outer[0][2]"},
		{"entity statement", []aastypes.IKey{
			k(aastypes.KeyTypesSubmodel, "urn:sm:1"),
			k(aastypes.KeyTypesEntity, "Ent"),
			k(aastypes.KeyTypesProperty, "P"),
		}, "Ent.P"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := observedPath(modelRef(c.keys...)); got != c.want {
				t.Errorf("observedPath = %q, want %q", got, c.want)
			}
		})
	}
}

// observedTarget yields the zero target for a nil reference, one without
// keys, and one whose first key is not an Identifiable the router knows.
func TestObservedTarget_Unresolvable(t *testing.T) {
	for name, ref := range map[string]aastypes.IReference{
		"nil":              nil,
		"no keys":          modelRef(),
		"global reference": globalRef("urn:ext"),
		"element first":    modelRef(aastypes.NewKey(aastypes.KeyTypesProperty, "P")),
	} {
		if got := observedTarget(ref); got != (aasref.ObservedTarget{}) {
			t.Errorf("%s: observedTarget = %+v, want zero", name, got)
		}
	}
}

// A reference mixing key kinds keeps every key in its broker key: the former
// identity took a GlobalReference key's value alone and dropped the rest.
func TestDiscoverFromSubmodel_BrokerKeyKeepsEveryKey(t *testing.T) {
	bee := newBEE(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:1")))
	bee.SetMessageBroker(modelRef(
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:x"),
		aastypes.NewKey(aastypes.KeyTypesGlobalReference, "urn:broker:g"),
	))
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})

	got := DiscoverFromSubmodel(sm)
	if len(got) != 1 {
		t.Fatalf("DiscoverFromSubmodel found %d elements, want 1", len(got))
	}
	want := aasref.ReferenceKey(aasref.ModelReference([]aasref.Key{
		{Type: "Submodel", Value: "urn:sm:x"},
		{Type: "GlobalReference", Value: "urn:broker:g"},
	}))
	if b := got[0].MessageBroker; want == "" || b != want || b == aasref.ReferenceKey("urn:broker:g") {
		t.Errorf("MessageBroker = %q, want the key of the whole reference %q", b, want)
	}
}
