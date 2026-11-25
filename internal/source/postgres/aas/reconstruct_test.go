package aas

import (
	"testing"
)

// Reference key `type` is stored by BaSyx Go as int(aastypes.KeyTypes). The
// reconstructor must map that integer to the spec KeyTypes literal rather than
// scanning it into a Go string (which errors on an int column; today that stops
// the replica engine at every AAS with a submodel reference).
func TestKeyTypeName(t *testing.T) {
	cases := []struct {
		in   int
		want string
	}{
		{1, "AssetAdministrationShell"},
		{5, "ConceptDescription"},
		{11, "GlobalReference"},
		{15, "Property"},
		{20, "Submodel"},
	}
	for _, c := range cases {
		if got, err := keyTypeName(c.in); err != nil || got != c.want {
			t.Errorf("keyTypeName(%d) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

// id_short and category are optional per the AAS metamodel, so queryCoreAAS's
// scan target for them must tolerate SQL NULL. A nil *string must not panic
// or scan-error — it must read back as "" like an absent value, which is what
// let a NULL id_short/category tear down the WAL stream on the first PATCH
// before this was fixed.
func TestDeref(t *testing.T) {
	if got := deref(nil); got != "" {
		t.Errorf("deref(nil) = %q, want empty string", got)
	}
	s := "warehouse"
	if got := deref(&s); got != "warehouse" {
		t.Errorf("deref(&%q) = %q, want %q", s, got, s)
	}
}

// setIfNotEmpty must omit the key entirely for a NULL/absent column (deref's
// "" result) rather than writing an empty-string value into the JSON body —
// the AAS SDK's Jsonable deserializer treats an empty idShort/category
// differently from an absent one.
func TestSetIfNotEmpty(t *testing.T) {
	m := map[string]any{}
	setIfNotEmpty(m, "idShort", deref(nil))
	if _, present := m["idShort"]; present {
		t.Errorf("setIfNotEmpty wrote key %q for a NULL column, want omitted", "idShort")
	}

	setIfNotEmpty(m, "category", deref(ptrString("Sensor")))
	if got := m["category"]; got != "Sensor" {
		t.Errorf("category = %v, want %q", got, "Sensor")
	}
}

func ptrString(s string) *string { return &s }
