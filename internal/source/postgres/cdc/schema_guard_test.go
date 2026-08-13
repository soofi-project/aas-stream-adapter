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

// TestSupportedSchemaVersionsCoversTheVerifiedRelease pins the version the
// mapping in internal/source/postgres was actually checked against, read live
// out of the evaluation stack's basyxsystem table. If a BaSyx Go bump drops it
// from the list, that is a decision to make deliberately rather than a line to
// lose in a diff.
func TestSupportedSchemaVersionsCoversTheVerifiedRelease(t *testing.T) {
	const verified = "v1.1.4"
	if !slices.Contains(SupportedSchemaVersions, verified) {
		t.Errorf("SupportedSchemaVersions = %v, missing the verified release %q",
			SupportedSchemaVersions, verified)
	}
}
