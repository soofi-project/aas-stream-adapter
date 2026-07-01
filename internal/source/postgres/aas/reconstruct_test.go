package aas

import (
	"testing"
)

// Reference key `type` is stored by BaSyx Go as int(aastypes.KeyTypes). The
// reconstructor must map that integer to the spec KeyTypes literal rather than
// scanning it into a Go string (which errors on an int column and dropped every
// AAS with a submodel reference into the id-only fallback).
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
		if got := keyTypeName(c.in); got != c.want {
			t.Errorf("keyTypeName(%d) = %q, want %q", c.in, got, c.want)
		}
	}
}
