package route

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// TestWireExample_SoftwareNameplate runs the example of docs/events.md end to end --
// a Software Nameplate whose InstalledVersion changes, while one
// BasicEventElement observes the collection SoftwareNameplateInstance around
// it -- through discovery, routing and the payload mapper, and pins the wire
// references in both perspectives: one key per level with concrete types
// (the collection typed from the source's AncestorKeyTypes), semantic IDs as
// References, the BEE's semanticId copied into sourceSemanticId, and the
// change type in changeType. The change perspective names the property that
// changed, with the property as payload; the observable perspective names
// the observed collection, with the collection as the commit left it.
func TestWireExample_SoftwareNameplate(t *testing.T) {
	str := func(s string) *string { return &s }
	gref := func(iri string) aastypes.IReference {
		return aastypes.NewReference(aastypes.ReferenceTypesExternalReference,
			[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesGlobalReference, iri)})
	}
	refJSON := func(iri string) map[string]any {
		return map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": iri}}}
	}

	version := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	version.SetIDShort(str("InstalledVersion"))
	version.SetSemanticID(gref("urn:sem:InstalledVersion"))
	version.SetValue(str("0.9.2.0"))
	instance := aastypes.NewSubmodelElementCollection()
	instance.SetIDShort(str("SoftwareNameplateInstance"))
	instance.SetSemanticID(gref("urn:sem:SoftwareNameplateInstance"))
	instance.SetValue([]aastypes.ISubmodelElement{version})

	observed := aastypes.NewReference(aastypes.ReferenceTypesModelReference, []aastypes.IKey{
		aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:ex:sm:swn"),
		aastypes.NewKey(aastypes.KeyTypesSubmodelElementCollection, "SoftwareNameplateInstance"),
	})
	bee := aastypes.NewBasicEventElement(observed, aastypes.DirectionOutput, aastypes.StateOfEventOn)
	bee.SetIDShort(str("OnUpdate"))
	bee.SetSemanticID(gref("urn:sem:SoftwareUpdateEvent"))
	bee.SetMessageTopic(str("swn"))

	sm := aastypes.NewSubmodel("urn:ex:sm:swn")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{instance, bee})
	regs := DiscoverFromSubmodel(sm)

	// The sources report the change at the property, with the collection
	// typed as its ancestor, and attach the submodel's post-image for the
	// observable perspective.
	change := &event.SubmodelEvent{
		Type:               event.SmeUpdated,
		SubmodelID:         "urn:ex:sm:swn",
		ElementIDShortPath: "SoftwareNameplateInstance.InstalledVersion",
		Element:            version,
		AncestorKeyTypes:   []string{"SubmodelElementCollection"},
		Submodel:           sm,
		Timestamp:          time.Date(2026, 8, 10, 18, 34, 15, 0, time.UTC),
	}
	sem := event.ChangeTypeSemantics{Created: "urn:ct:Created", Updated: "urn:ct:Updated", Deleted: "urn:ct:Deleted"}
	wantSource := event.ModelReference("Submodel", "urn:ex:sm:swn", "BasicEventElement", "OnUpdate")

	for _, tc := range []struct {
		persp         Perspective
		wantObserved  map[string]any
		wantSemID     map[string]any
		wantPayloadID string
	}{
		{PerspectiveChange,
			event.ModelReference("Submodel", "urn:ex:sm:swn", "SubmodelElementCollection", "SoftwareNameplateInstance", "Property", "InstalledVersion"),
			refJSON("urn:sem:InstalledVersion"), "InstalledVersion"},
		{PerspectiveObservable,
			event.ModelReference("Submodel", "urn:ex:sm:swn", "SubmodelElementCollection", "SoftwareNameplateInstance"),
			refJSON("urn:sem:SoftwareNameplateInstance"), "SoftwareNameplateInstance"},
	} {
		r := &BasicEventElementRouter{Index: indexWith(regs...), Perspective: tc.persp}
		out := routeDests(t, r, change)
		if len(out) != 1 {
			t.Fatalf("%s: Route = %v, want 1 routed event", tc.persp, out)
		}
		p, err := event.ToIDTAPayload(out[0].Event, out[0].Envelope, sem)
		if err != nil {
			t.Fatalf("%s: ToIDTAPayload: %v", tc.persp, err)
		}
		// Round-trip through JSON so the assertions see the wire, not Go values.
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatalf("%s: marshal: %v", tc.persp, err)
		}
		var wire map[string]any
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatalf("%s: unmarshal: %v", tc.persp, err)
		}
		t.Logf("%s:\n%s", tc.persp, raw)

		check := func(field string, want any) {
			t.Helper()
			got := wire[field]
			if wm, ok := want.(map[string]any); ok {
				wantJSON, _ := json.Marshal(wm)
				var norm any
				_ = json.Unmarshal(wantJSON, &norm)
				want = norm
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s = %v, want %v", tc.persp, field, got, want)
			}
		}
		check("source", wantSource)
		check("sourceSemanticId", refJSON("urn:sem:SoftwareUpdateEvent"))
		check("changeType", "urn:ct:Updated")
		check("observableReference", tc.wantObserved)
		check("observableSemanticId", tc.wantSemID)
		if body, _ := wire["payload"].(map[string]any); body["idShort"] != tc.wantPayloadID {
			t.Errorf("%s: payload idShort = %v, want %s", tc.persp, body["idShort"], tc.wantPayloadID)
		}
	}
}
