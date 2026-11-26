package aasref

import (
	"encoding/json"
	"reflect"
	"testing"
)

// A typed reference serialises to exactly the map ModelReference builds, so
// moving the router to SDK references leaves the wire bytes unchanged.
func TestTypedModelReferenceMatchesWireMap(t *testing.T) {
	keys := []Key{{"Submodel", "urn:sm:1"}, {"SubmodelElementCollection", "C"}, {"BasicEventElement", "Evt"}}
	ref, err := TypedModelReference(keys)
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReferenceJSONStrict(ref)
	if err != nil {
		t.Fatal(err)
	}
	want := ModelReference(keys)
	gb, _ := json.Marshal(got)
	wb, _ := json.Marshal(want)
	if string(gb) != string(wb) {
		t.Errorf("wire = %s, want %s", gb, wb)
	}
}

// A key type Part 1 does not define is rejected where the reference is
// built, instead of reaching the wire.
func TestTypedModelReferenceRejectsUnknownKeyType(t *testing.T) {
	if _, err := TypedModelReference([]Key{{"Submodel", "urn:sm:1"}, {"Gadget", "x"}}); err == nil {
		t.Fatal("want an error for an unknown key type")
	}
}

func TestTypedModelReferenceEmpty(t *testing.T) {
	ref, err := TypedModelReference(nil)
	if ref != nil || err != nil {
		t.Errorf("TypedModelReference(nil) = %v, %v, want nil, nil", ref, err)
	}
}

// A semanticId map round-trips through the SDK unchanged.
func TestTypedReferenceRoundTrip(t *testing.T) {
	m := map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:sem:1"}}}
	ref, err := TypedReference(m)
	if err != nil {
		t.Fatal(err)
	}
	back, err := ReferenceJSONStrict(ref)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back, m) {
		t.Errorf("round trip = %v, want %v", back, m)
	}
	if ref, err := TypedReference(nil); ref != nil || err != nil {
		t.Errorf("TypedReference(nil) = %v, %v, want nil, nil", ref, err)
	}
}

func TestTypedReferenceRejectsMalformed(t *testing.T) {
	if _, err := TypedReference(map[string]any{"type": "ModelReference", "keys": "not-a-list"}); err == nil {
		t.Fatal("want an error for a malformed reference")
	}
}
