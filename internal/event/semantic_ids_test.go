package event

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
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
	const expectedPrefix = "https://fai2.cos.dfki.de/aas/ChangeType/"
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

func TestLoadChangeTypeSemantics_Defaults(t *testing.T) {
	// Force defaults regardless of the ambient environment: an empty value
	// is treated as "not set" by LoadChangeTypeSemantics.
	t.Setenv("AAS_EVENT_SEMID_CREATED", "")
	t.Setenv("AAS_EVENT_SEMID_UPDATED", "")
	t.Setenv("AAS_EVENT_SEMID_DELETED", "")

	s := LoadChangeTypeSemantics()
	if s.Created != IRIChangeTypeCreated {
		t.Errorf("Created = %q, want %q", s.Created, IRIChangeTypeCreated)
	}
	if s.Updated != IRIChangeTypeUpdated {
		t.Errorf("Updated = %q, want %q", s.Updated, IRIChangeTypeUpdated)
	}
	if s.Deleted != IRIChangeTypeDeleted {
		t.Errorf("Deleted = %q, want %q", s.Deleted, IRIChangeTypeDeleted)
	}
}

func TestLoadChangeTypeSemantics_FullOverride(t *testing.T) {
	t.Setenv("AAS_EVENT_SEMID_CREATED", "https://example.com/Created")
	t.Setenv("AAS_EVENT_SEMID_UPDATED", "https://example.com/Updated")
	t.Setenv("AAS_EVENT_SEMID_DELETED", "https://example.com/Deleted")

	s := LoadChangeTypeSemantics()
	if s.Created != "https://example.com/Created" {
		t.Errorf("Created = %q, want override", s.Created)
	}
	if s.Updated != "https://example.com/Updated" {
		t.Errorf("Updated = %q, want override", s.Updated)
	}
	if s.Deleted != "https://example.com/Deleted" {
		t.Errorf("Deleted = %q, want override", s.Deleted)
	}
}

func TestLoadChangeTypeSemantics_PartialOverride(t *testing.T) {
	t.Setenv("AAS_EVENT_SEMID_UPDATED", "https://example.com/Updated")

	s := LoadChangeTypeSemantics()
	if s.Created != IRIChangeTypeCreated {
		t.Errorf("Created = %q, want default %q", s.Created, IRIChangeTypeCreated)
	}
	if s.Updated != "https://example.com/Updated" {
		t.Errorf("Updated = %q, want override", s.Updated)
	}
	if s.Deleted != IRIChangeTypeDeleted {
		t.Errorf("Deleted = %q, want default %q", s.Deleted, IRIChangeTypeDeleted)
	}
}

func TestIDTAEventPayload_JSONTags(t *testing.T) {
	p := IDTAEventPayload{
		Source:               ModelReference("Submodel", "urn:sm:src", "BasicEventElement", "Evt"),
		SourceSemanticID:     map[string]any{"type": "ExternalReference"},
		ChangeType:           IRIChangeTypeUpdated,
		ObservableReference:  ModelReference("AssetAdministrationShell", "obs"),
		ObservableSemanticID: map[string]any{"type": "ExternalReference"},
		Topic:                "top",
		SubjectID:            ModelReference("AssetAdministrationShell", "urn:subject"),
		Timestamp:            time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Payload:              []byte(`{}`),
	}

	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	s := string(raw)

	for _, key := range []string{
		`"sourceSemanticId"`,
		`"changeType"`,
		`"observableSemanticId"`,
		`"subjectId"`,
	} {
		if !strings.Contains(s, key) {
			t.Errorf("JSON output missing %q; got %s", key, s)
		}
	}

	for _, bad := range []string{
		`"sourceSemanticID"`,
		`"observableSemanticID"`,
		`"subjectID"`,
	} {
		if strings.Contains(s, bad) {
			t.Errorf("JSON output contains old casing %q; got %s", bad, s)
		}
	}
}
