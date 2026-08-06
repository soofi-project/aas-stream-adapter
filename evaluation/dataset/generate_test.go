package dataset

import (
	"encoding/json"
	"strings"
	"testing"
)

func compactLen(t *testing.T, v any) int {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return len(b)
}

func TestGenerateBundleIsDeterministic(t *testing.T) {
	p := DefaultParams(3, 1234)
	for shellIdx := range 3 {
		a := compactJSON(t, GenerateBundle(p, shellIdx))
		b := compactJSON(t, GenerateBundle(p, shellIdx))
		if a != b {
			t.Errorf("shell %d: two generations differ with the same seed", shellIdx)
		}
	}
}

func TestGenerateBundleDiffersBySeed(t *testing.T) {
	a := compactJSON(t, GenerateBundle(DefaultParams(1, 1), 0))
	b := compactJSON(t, GenerateBundle(DefaultParams(1, 2), 0))
	if a == b {
		t.Error("different seeds produced identical output")
	}
}

func TestGenerateBundleDiffersByShellIndex(t *testing.T) {
	p := DefaultParams(2, 99)
	if compactJSON(t, GenerateBundle(p, 0)) == compactJSON(t, GenerateBundle(p, 1)) {
		t.Error("two shell indices produced identical output")
	}
}

func compactJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}

func TestGenerateBundleShellReferencesItsSubmodels(t *testing.T) {
	p := DefaultParams(1, 7)
	b := GenerateBundle(p, 0)

	if got := len(b.Submodels); got != p.SubmodelsPerShell {
		t.Fatalf("submodels = %d, want %d", got, p.SubmodelsPerShell)
	}
	refs, ok := b.Shell["submodels"].([]map[string]any)
	if !ok {
		t.Fatalf("shell submodels refs have type %T, want []map[string]any", b.Shell["submodels"])
	}
	if len(refs) != len(b.Submodels) {
		t.Fatalf("refs = %d, submodels = %d", len(refs), len(b.Submodels))
	}
	for i, ref := range refs {
		keys := ref["keys"].([]map[string]any)
		got := keys[0]["value"].(string)
		want := b.Submodels[i]["id"].(string)
		if got != want {
			t.Errorf("ref %d = %q, want %q", i, got, want)
		}
	}
}

// renderable mirrors writepath.renderable so this package's tests stand alone.
// A copy can drift, so it is NOT what guards the coupling: writepath's
// TestEveryGeneratedValueTypeIsRenderable imports this package and checks the
// generated value types against the real predicate. That test is the
// authoritative one; this copy only keeps the generator's own tests readable.
func renderable(valueType string) bool {
	switch valueType {
	case "xs:int", "xs:integer", "xs:long", "xs:short", "xs:byte",
		"xs:unsignedInt", "xs:unsignedLong", "xs:unsignedShort", "xs:unsignedByte",
		"xs:nonNegativeInteger", "xs:positiveInteger",
		"xs:double", "xs:float", "xs:decimal",
		"xs:boolean",
		"xs:string", "":
		return true
	}
	return false
}

func TestTopLevelPropertiesAreDiscoverableTargets(t *testing.T) {
	p := DefaultParams(1, 5)
	b := GenerateBundle(p, 0)

	for _, sm := range b.Submodels {
		elements := sm["submodelElements"].([]map[string]any)
		targets := 0
		for _, el := range elements {
			if el["modelType"] != "Property" {
				continue
			}
			vt := el["valueType"].(string)
			if !renderable(vt) {
				t.Errorf("submodel %v: top-level Property %v has non-renderable valueType %q",
					sm["id"], el["idShort"], vt)
				continue
			}
			targets++
		}
		if targets != p.ElementsPerSubmodel {
			t.Errorf("submodel %v: %d discoverable top-level Properties, want %d",
				sm["id"], targets, p.ElementsPerSubmodel)
		}
	}
}

func TestFillerIsNestedSoItIsNotADiscoveredTarget(t *testing.T) {
	// A target far above the default forces a lot of filler; none of it may
	// surface as a top-level Property.
	p := DefaultParams(1, 11)
	p.TargetSubmodelBytes = 50_000
	sm := GenerateBundle(p, 0).Submodels[0]

	elements := sm["submodelElements"].([]map[string]any)
	var payload map[string]any
	props := 0
	for _, el := range elements {
		switch el["modelType"] {
		case "Property":
			props++
			if strings.HasPrefix(el["idShort"].(string), "Filler_") {
				t.Errorf("filler element %v leaked to the top level", el["idShort"])
			}
		case "SubmodelElementCollection":
			payload = el
		}
	}
	if props != p.ElementsPerSubmodel {
		t.Errorf("top-level Properties = %d, want %d", props, p.ElementsPerSubmodel)
	}
	if payload == nil {
		t.Fatal("no Payload container although the target requires filler")
	}
	if got := payload["idShort"]; got != payloadContainer {
		t.Errorf("container idShort = %v, want %q", got, payloadContainer)
	}
	if n := len(payload["value"].([]map[string]any)); n == 0 {
		t.Error("Payload container is empty although the target requires filler")
	}
}

func TestTargetSubmodelBytesIsReached(t *testing.T) {
	for _, target := range []int{2_000, 8_800, 40_000} {
		p := DefaultParams(1, 3)
		p.TargetSubmodelBytes = target
		for smIdx, sm := range GenerateBundle(p, 0).Submodels {
			got := compactLen(t, sm)
			if got < target {
				t.Errorf("target %d, submodel %d: %d bytes, below target", target, smIdx, got)
			}
			// One filler element is ~110 bytes serialised; the loop stops at
			// the first element that crosses the target, so the overshoot is
			// bounded by one element. 512 bytes is comfortable slack.
			if got > target+512 {
				t.Errorf("target %d, submodel %d: %d bytes, overshoots by more than one filler element", target, smIdx, got)
			}
		}
	}
}

func TestSmallTargetProducesNoFiller(t *testing.T) {
	p := DefaultParams(1, 3)
	p.TargetSubmodelBytes = 1 // any submodel already exceeds this
	sm := GenerateBundle(p, 0).Submodels[0]
	for _, el := range sm["submodelElements"].([]map[string]any) {
		if el["modelType"] == "SubmodelElementCollection" {
			t.Error("Payload container added although the submodel already met the target")
		}
	}
}

func TestNormalizeFillsDefaults(t *testing.T) {
	got := Params{Shells: 5}.Normalize()
	if got.SubmodelsPerShell != DefaultSubmodelsPerShell ||
		got.ElementsPerSubmodel != DefaultElementsPerSubmodel ||
		got.TargetSubmodelBytes != DefaultTargetSubmodelBytes ||
		got.IDPrefix == "" {
		t.Errorf("Normalize left fields unset: %+v", got)
	}
	if got.Shells != 5 {
		t.Errorf("Normalize changed Shells to %d", got.Shells)
	}
}

func TestValidateRejectsUnusableParams(t *testing.T) {
	cases := map[string]Params{
		"no shells":   {Shells: 0, SubmodelsPerShell: 1, ElementsPerSubmodel: 1, TargetSubmodelBytes: 1},
		"no submodel": {Shells: 1, SubmodelsPerShell: 0, ElementsPerSubmodel: 1, TargetSubmodelBytes: 1},
		"no elements": {Shells: 1, SubmodelsPerShell: 1, ElementsPerSubmodel: 0, TargetSubmodelBytes: 1},
		"no bytes":    {Shells: 1, SubmodelsPerShell: 1, ElementsPerSubmodel: 1, TargetSubmodelBytes: 0},
	}
	for name, p := range cases {
		if err := p.Validate(); err == nil {
			t.Errorf("%s: Validate returned nil", name)
		}
	}
	ok := DefaultParams(1, 0)
	if err := ok.Validate(); err != nil {
		t.Errorf("valid params rejected: %v", err)
	}
}

func TestIDsAreUniqueAcrossTheDataset(t *testing.T) {
	p := DefaultParams(4, 42)
	seen := map[string]bool{}
	for shellIdx := range p.Shells {
		b := GenerateBundle(p, shellIdx)
		for _, id := range append([]string{b.Shell["id"].(string)}, submodelIDs(b)...) {
			if seen[id] {
				t.Errorf("duplicate id %q", id)
			}
			seen[id] = true
		}
	}
	want := p.Shells * (1 + p.SubmodelsPerShell)
	if len(seen) != want {
		t.Errorf("ids = %d, want %d", len(seen), want)
	}
}

func submodelIDs(b Bundle) []string {
	ids := make([]string, 0, len(b.Submodels))
	for _, sm := range b.Submodels {
		ids = append(ids, sm["id"].(string))
	}
	return ids
}

func TestInitialValuesAreLexicallyValid(t *testing.T) {
	p := DefaultParams(1, 8)
	p.ElementsPerSubmodel = len(renderableValueTypes)
	for _, sm := range GenerateBundle(p, 0).Submodels {
		for _, el := range sm["submodelElements"].([]map[string]any) {
			if el["modelType"] != "Property" {
				continue
			}
			v, ok := el["value"].(string)
			if !ok || v == "" {
				t.Errorf("%v: value is not a non-empty string: %#v", el["idShort"], el["value"])
				continue
			}
			if el["valueType"] == "xs:boolean" && v != "true" && v != "false" {
				t.Errorf("%v: xs:boolean value %q", el["idShort"], v)
			}
		}
	}
}

func TestValidateRejectsAbsurdTargetSize(t *testing.T) {
	p := DefaultParams(1, 1)
	p.TargetSubmodelBytes = maxTargetSubmodelBytes + 1
	if err := p.Validate(); err == nil {
		t.Error("Validate accepted a target size above the bound")
	}
	p.TargetSubmodelBytes = maxTargetSubmodelBytes
	if err := p.Validate(); err != nil {
		t.Errorf("Validate rejected the boundary value: %v", err)
	}
}
