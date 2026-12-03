package cdc

import (
	"errors"
	"slices"
	"strings"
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
// chart); v1.2.3 is BaSyx Go 1.1.5; v1.2.4 is BaSyx Go 1.1.6, the version the
// evaluation runs on. All
// must stay in the list — dropping any of them is a deliberate decision, not a line lost in a diff.
func TestSupportedSchemaVersionsCoversTheVerifiedReleases(t *testing.T) {
	for _, verified := range []string{"v1.1.4", "v1.1.11", "v1.2.3", "v1.2.4"} {
		if !slices.Contains(SupportedSchemaVersions, verified) {
			t.Errorf("SupportedSchemaVersions = %v, missing the verified release %q",
				SupportedSchemaVersions, verified)
		}
	}
}

// A missing marker is refused before anything alters the primary: the
// replica, migrated by the configuration service, always has one, so a
// primary without one could never match it.
func TestCheckSchemaVersion(t *testing.T) {
	cases := []struct {
		name, version, state string
		ok                   bool
		mention              string
	}{
		{"supported and clean", "v1.2.3", "clean", true, ""},
		{"v1.2.4 (BaSyx Go 1.1.6) supported", "v1.2.4", "clean", true, ""},
		{"missing marker", "", "", false, schemaVersionTable},
		{"mid-migration", "v1.2.3", "dirty", false, "mid-migration"},
		{"unsupported", "v1.2.5", "clean", false, "v1.2.5"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := checkSchemaVersion(c.version, c.state)
			if c.ok {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrUnsupportedSchema) {
				t.Fatalf("err = %v, want ErrUnsupportedSchema", err)
			}
			if !strings.Contains(err.Error(), c.mention) {
				t.Errorf("error %q does not mention %q", err, c.mention)
			}
		})
	}
}
