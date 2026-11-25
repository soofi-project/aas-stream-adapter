package cdc

import (
	"slices"
	"testing"
)

// TestSupportedSchemaVersionsIsNotEmpty: an empty list would make the guard
// reject every database, including the one it was written against. It is a
// claim about what has been verified, so it must name at least one version.
func TestSupportedSchemaVersionsIsNotEmpty(t *testing.T) {
	if len(SupportedSchemaVersions) == 0 {
		t.Fatal("SupportedSchemaVersions is empty — the guard would refuse every database")
	}
}

// TestSupportedSchemaVersionsCoversTheVerifiedReleases pins the versions the
// mapping in internal/source/postgres was actually checked against. v1.1.4 is
// the original verification; v1.1.11 is what the current BaSyx Go build's
// configuration service migrates a fresh database to (the official Helm
// chart); v1.2.3 is BaSyx Go 1.1.5, the version the evaluation runs on. All
// must stay in the list — dropping any of them is a deliberate decision, not a line lost in a diff.
func TestSupportedSchemaVersionsCoversTheVerifiedReleases(t *testing.T) {
	for _, verified := range []string{"v1.1.4", "v1.1.11", "v1.2.3"} {
		if !slices.Contains(SupportedSchemaVersions, verified) {
			t.Errorf("SupportedSchemaVersions = %v, missing the verified release %q",
				SupportedSchemaVersions, verified)
		}
	}
}
