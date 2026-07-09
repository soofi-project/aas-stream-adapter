package basyx

import (
	"encoding/base64"
	"errors"
	"net/http"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

var testSem = event.ChangeTypeSemantics{
	Created: event.IRIChangeTypeCreated,
	Updated: event.IRIChangeTypeUpdated,
	Deleted: event.IRIChangeTypeDeleted,
}

// ref builds a ModelReference map with alternating type/value key pairs,
// mirroring event.modelReference.
func ref(keyTypesAndValues ...string) map[string]any {
	keys := make([]any, 0, len(keyTypesAndValues)/2)
	for i := 0; i < len(keyTypesAndValues); i += 2 {
		keys = append(keys, map[string]any{
			"type":  keyTypesAndValues[i],
			"value": keyTypesAndValues[i+1],
		})
	}
	return map[string]any{"type": "ModelReference", "keys": keys}
}

func payload(semID string, observable map[string]any, body any) event.IDTAEventPayload {
	return event.IDTAEventPayload{
		SourceSemanticID:    semID,
		ObservableReference: observable,
		Payload:             body,
	}
}

func TestEncodeID(t *testing.T) {
	// Padded URL-safe base64: the raw '+/' of std encoding become '-_', and
	// padding is kept (BaSyx expects the padded form).
	id := "https://example.com/ids/sm/123?x=äöü"
	want := base64.URLEncoding.EncodeToString([]byte(id))
	if got := EncodeID(id); got != want {
		t.Fatalf("EncodeID = %q, want %q", got, want)
	}
	if got := EncodeID("ab"); got != "YWI=" {
		t.Fatalf("EncodeID(ab) = %q, want padded YWI=", got)
	}
}

func TestSubmodelElementPath(t *testing.T) {
	tests := []struct {
		name        string
		idShortPath string
		want        string
	}{
		{"simple", "temperature", "/submodels/" + EncodeID("urn:sm:1") + "/submodel-elements/temperature"},
		{"nested", "coll.temp", "/submodels/" + EncodeID("urn:sm:1") + "/submodel-elements/coll.temp"},
		{"list index kept literal", "sensors[0].temp", "/submodels/" + EncodeID("urn:sm:1") + "/submodel-elements/sensors[0].temp"},
		{"segment escaping", "a b.c/d", "/submodels/" + EncodeID("urn:sm:1") + "/submodel-elements/a%20b.c%2Fd"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := SubmodelElementPath("urn:sm:1", tt.idShortPath); got != tt.want {
				t.Fatalf("SubmodelElementPath = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestMapOperation_Matrix(t *testing.T) {
	body := map[string]any{"idShort": "x"}
	smeRef := ref("Submodel", "urn:sm:1", "SubmodelElement", "sensors")

	tests := []struct {
		name       string
		p          event.IDTAEventPayload
		wantMethod string
		wantPath   string
		wantBody   bool
		wantChange string
		wantEntity string
		wantID     string
	}{
		{"shell created", payload(testSem.Created, ref("AssetAdministrationShell", "urn:aas:1"), body),
			http.MethodPost, "/shells", true, ChangeCreated, EntityShell, "urn:aas:1"},
		{"shell updated", payload(testSem.Updated, ref("AssetAdministrationShell", "urn:aas:1"), body),
			http.MethodPut, ShellPath("urn:aas:1"), true, ChangeUpdated, EntityShell, "urn:aas:1"},
		{"shell deleted", payload(testSem.Deleted, ref("AssetAdministrationShell", "urn:aas:1"), nil),
			http.MethodDelete, ShellPath("urn:aas:1"), false, ChangeDeleted, EntityShell, "urn:aas:1"},
		{"submodel created", payload(testSem.Created, ref("Submodel", "urn:sm:1"), body),
			http.MethodPost, "/submodels", true, ChangeCreated, EntitySubmodel, "urn:sm:1"},
		{"submodel updated", payload(testSem.Updated, ref("Submodel", "urn:sm:1"), body),
			http.MethodPut, SubmodelPath("urn:sm:1"), true, ChangeUpdated, EntitySubmodel, "urn:sm:1"},
		{"submodel deleted", payload(testSem.Deleted, ref("Submodel", "urn:sm:1"), nil),
			http.MethodDelete, SubmodelPath("urn:sm:1"), false, ChangeDeleted, EntitySubmodel, "urn:sm:1"},
		{"cd created", payload(testSem.Created, ref("ConceptDescription", "urn:cd:1"), body),
			http.MethodPost, "/concept-descriptions", true, ChangeCreated, EntityConceptDescription, "urn:cd:1"},
		{"cd updated", payload(testSem.Updated, ref("ConceptDescription", "urn:cd:1"), body),
			http.MethodPut, ConceptDescriptionPath("urn:cd:1"), true, ChangeUpdated, EntityConceptDescription, "urn:cd:1"},
		{"cd deleted", payload(testSem.Deleted, ref("ConceptDescription", "urn:cd:1"), nil),
			http.MethodDelete, ConceptDescriptionPath("urn:cd:1"), false, ChangeDeleted, EntityConceptDescription, "urn:cd:1"},
		{"sme created is upsert PUT", payload(testSem.Created, smeRef, body),
			http.MethodPut, SubmodelElementPath("urn:sm:1", "sensors"), true, ChangeCreated, EntitySubmodelElement, "urn:sm:1/sensors"},
		{"sme updated", payload(testSem.Updated, smeRef, body),
			http.MethodPut, SubmodelElementPath("urn:sm:1", "sensors"), true, ChangeUpdated, EntitySubmodelElement, "urn:sm:1/sensors"},
		{"sme deleted", payload(testSem.Deleted, smeRef, nil),
			http.MethodDelete, SubmodelElementPath("urn:sm:1", "sensors"), false, ChangeDeleted, EntitySubmodelElement, "urn:sm:1/sensors"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			op, err := MapOperation(tt.p, testSem)
			if err != nil {
				t.Fatalf("MapOperation: %v", err)
			}
			if op.Method != tt.wantMethod || op.Path != tt.wantPath {
				t.Errorf("got %s %s, want %s %s", op.Method, op.Path, tt.wantMethod, tt.wantPath)
			}
			if tt.wantBody && string(op.Body) != `{"idShort":"x"}` {
				t.Errorf("body = %q, want marshalled payload", op.Body)
			}
			if !tt.wantBody && op.Body != nil {
				t.Errorf("body = %q, want nil", op.Body)
			}
			if op.ChangeKind != tt.wantChange || op.EntityKind != tt.wantEntity || op.ID != tt.wantID {
				t.Errorf("kind/entity/id = %s/%s/%s, want %s/%s/%s",
					op.ChangeKind, op.EntityKind, op.ID, tt.wantChange, tt.wantEntity, tt.wantID)
			}
		})
	}
}

func TestMapOperation_SMEListNotation(t *testing.T) {
	// A SubmodelElementList child is addressed with [index] per AASd-128; the
	// bracket notation must survive into the path.
	observable := map[string]any{
		"type": "ModelReference",
		"keys": []any{
			map[string]any{"type": "Submodel", "value": "urn:sm:1"},
			map[string]any{"type": "SubmodelElementList", "value": "sensors"},
			map[string]any{"type": "Property", "value": "0"},
		},
	}
	op, err := MapOperation(payload(testSem.Updated, observable, map[string]any{"v": 1}), testSem)
	if err != nil {
		t.Fatalf("MapOperation: %v", err)
	}
	want := SubmodelPath("urn:sm:1") + "/submodel-elements/sensors[0]"
	if op.Path != want {
		t.Fatalf("path = %q, want %q", op.Path, want)
	}
}

// TestMapOperation_DegenerateReferenceHazard pins a known, latent wire-format
// ambiguity (see FINDINGS.md "IN-Pfad-Apply: degenerierte SME-/SmRef-Events"):
// an SME event whose observableReference degenerated to a bare Submodel key
// (the OUT mapper's fallback when no idShort/path is available) is
// indistinguishable from a whole-Submodel operation and IS applied as one —
// including DELETE of the entire Submodel. Today's sources always carry the
// path, so this cannot fire; if this test breaks while touching #81/#86,
// re-read the FINDINGS entry before "fixing" it.
func TestMapOperation_DegenerateReferenceHazard(t *testing.T) {
	op, err := MapOperation(payload(testSem.Deleted, ref("Submodel", "urn:sm:1"), nil), testSem)
	if err != nil {
		t.Fatalf("MapOperation: %v", err)
	}
	if op.Method != http.MethodDelete || op.Path != SubmodelPath("urn:sm:1") || op.EntityKind != EntitySubmodel {
		t.Fatalf("pinned behavior changed: got %s %s (%s)", op.Method, op.Path, op.EntityKind)
	}
}

func TestMapOperation_Skip(t *testing.T) {
	body := map[string]any{"x": 1}
	tests := []struct {
		name string
		p    event.IDTAEventPayload
	}{
		{"unknown semanticId", payload("urn:something:else", ref("Submodel", "urn:sm:1"), body)},
		{"nil observable", payload(testSem.Created, nil, body)},
		{"empty keys", payload(testSem.Created, map[string]any{"type": "ModelReference", "keys": []any{}}, body)},
		{"unknown key type", payload(testSem.Created, ref("GlobalReference", "urn:x:1"), body)},
		{"create without payload", payload(testSem.Created, ref("Submodel", "urn:sm:1"), nil)},
		{"update without payload", payload(testSem.Updated, ref("Shell", "urn:aas:1"), nil)},
		{"multi-key not starting with Submodel", payload(testSem.Created, ref("AssetAdministrationShell", "urn:aas:1", "SubmodelElement", "x"), body)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := MapOperation(tt.p, testSem)
			if !errors.Is(err, ErrSkip) {
				t.Fatalf("err = %v, want ErrSkip", err)
			}
		})
	}
}
