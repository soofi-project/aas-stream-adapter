package scanner

import (
	"fmt"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// keyTypeName and referenceTypeName decode BaSyx Go's integer enum columns.
// They must agree with the SDK's own names for every defined value, so the
// scan's semanticId matches the one the live stream reads from the
// reconstructed submodel, and name an undefined value instead of guessing.
func TestKeyTypeName_MatchesSDK(t *testing.T) {
	for kt := 0; ; kt++ {
		want, ok := stringification.KeyTypesToString(aastypes.KeyTypes(kt))
		if !ok {
			if got := keyTypeName(kt); got != fmt.Sprintf("KeyTypes(%d)", kt) {
				t.Errorf("keyTypeName(%d) = %q, want the undefined marker", kt, got)
			}
			return
		}
		if got := keyTypeName(kt); got != want {
			t.Errorf("keyTypeName(%d) = %q, want %q", kt, got, want)
		}
	}
}

func TestReferenceTypeName_MatchesSDK(t *testing.T) {
	for _, rt := range []aastypes.ReferenceTypes{
		aastypes.ReferenceTypesExternalReference,
		aastypes.ReferenceTypesModelReference,
	} {
		want, ok := stringification.ReferenceTypesToString(rt)
		if !ok {
			t.Fatalf("SDK has no name for ReferenceTypes(%d)", rt)
		}
		if got := referenceTypeName(int(rt)); got != want {
			t.Errorf("referenceTypeName(%d) = %q, want %q", rt, got, want)
		}
	}
	if got := referenceTypeName(7); got != "ReferenceTypes(7)" {
		t.Errorf("referenceTypeName(7) = %q, want the undefined marker", got)
	}
}
