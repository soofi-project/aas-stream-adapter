package aas

import (
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// An unknown integer in a submodel reference or a specificAssetId reference stops the derivation instead of
// falling back to ModelReference or GlobalReference; see the submodel
// package's test of the same name for why.
func TestUnknownEnumInShellReferenceIsAnError(t *testing.T) {
	for name, tc := range map[string]struct {
		rule pgqtest.Rule
		want string
	}{
		"ReferenceTypes":                   {pgqtest.Rule{Match: smRefs, Rows: [][]any{{int64(3), 99, nil}}}, "unknown ReferenceTypes value 99"},
		"KeyTypes":                         {pgqtest.Rule{Match: smRefKeys, Rows: [][]any{{99, "urn:sm"}}}, "unknown KeyTypes value 99"},
		"externalSubjectId ReferenceTypes": {pgqtest.Rule{Match: extRef, Rows: [][]any{{99, nil}}}, "unknown ReferenceTypes value 99"},
		"externalSubjectId KeyTypes":       {pgqtest.Rule{Match: extKeys, Rows: [][]any{{99, "urn:x"}}}, "unknown KeyTypes value 99"},
		"supplemental ReferenceTypes":      {pgqtest.Rule{Match: suppRefs, Rows: [][]any{{int64(8), 99, nil}}}, "unknown ReferenceTypes value 99"},
		"supplemental KeyTypes":            {pgqtest.Rule{Match: suppKeys, Rows: [][]any{{99, "urn:x"}}}, "unknown KeyTypes value 99"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleShell(t, tc.rule)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("assembleAASMap error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}
