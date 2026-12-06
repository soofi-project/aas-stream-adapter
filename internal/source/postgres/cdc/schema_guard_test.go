package cdc

import (
	"errors"
	"os"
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

// TestGuardMatchesEmbeddedReadPath pins one build to one BaSyx Go release:
// the guard accepts exactly the schema of the release whose read path is
// embedded (third_party/basyx-go-components/VERSION). Re-embedding another
// release without moving the guard, or the reverse, fails here.
func TestGuardMatchesEmbeddedReadPath(t *testing.T) {
	// BaSyx Go release → the schema version its configuration service
	// leaves behind.
	schemaOf := map[string]string{"v1.1.6": "v1.2.4"}

	raw, err := os.ReadFile("../../../../third_party/basyx-go-components/VERSION")
	if err != nil {
		t.Fatal(err)
	}
	var tag string
	for _, line := range strings.Split(string(raw), "\n") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "tag="); ok {
			tag = v
		}
	}
	want, ok := schemaOf[tag]
	if !ok {
		t.Fatalf("embedded BaSyx Go %q: its schema version is not recorded in this test", tag)
	}
	if !slices.Equal(SupportedSchemaVersions, []string{want}) {
		t.Fatalf("SupportedSchemaVersions = %v, want exactly [%s] for the embedded BaSyx Go %s",
			SupportedSchemaVersions, want, tag)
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
		{"v1.2.4 (BaSyx Go 1.1.6) supported", "v1.2.4", "clean", true, ""},
		{"v1.2.3 (BaSyx Go 1.1.5) refused", "v1.2.3", "clean", false, "v1.2.3"},
		{"v1.1.11 refused", "v1.1.11", "clean", false, "v1.1.11"},
		{"missing marker", "", "", false, schemaVersionTable},
		{"mid-migration", "v1.2.4", "dirty", false, "mid-migration"},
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
