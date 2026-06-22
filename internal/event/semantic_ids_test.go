package event

import (
	"strings"
	"testing"
)

func TestIRIChangeTypeConstants(t *testing.T) {
	cases := []struct {
		name string
		iri  string
	}{
		{"IRIChangeTypeCreated", IRIChangeTypeCreated},
		{"IRIChangeTypeUpdated", IRIChangeTypeUpdated},
		{"IRIChangeTypeDeleted", IRIChangeTypeDeleted},
	}
	const expectedPrefix = "https://admin-shell.io/aas/3/0/"
	for _, c := range cases {
		if c.iri == "" {
			t.Errorf("%s is empty", c.name)
			continue
		}
		if !strings.HasPrefix(c.iri, expectedPrefix) {
			t.Errorf("%s = %q, want prefix %q", c.name, c.iri, expectedPrefix)
		}
	}
}
