package aas

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// The shell's assetInformation, specificAssetIds and submodel references are
// read as BaSyx Go 1.1.5 reads them for GET /shells/{id}: type and keys from
// the relational rows, the referredSemanticId from the payload tables, a
// specificAssetId's semanticId from its payload alone, and the thumbnail from
// thumbnail_file_element.

func jsonOf(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestShellAttributesFromSideTables(t *testing.T) {
	shell, err := assembleShell(t)
	if err != nil {
		t.Fatalf("assembleAASMap: %v", err)
	}
	if _, err := jsonization.AssetAdministrationShellFromJsonable(shell); err != nil {
		t.Fatalf("assembled shell does not deserialize: %v", err)
	}
	ai := shell["assetInformation"].(map[string]any)
	want := map[string]any{
		"assetKind":        "Instance",
		"globalAssetId":    "urn:asset",
		"defaultThumbnail": map[string]any{"path": "/thumb.png", "contentType": "image/png"},
		"specificAssetIds": []any{map[string]any{
			"name": "serial", "value": "S1",
			"semanticId": map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:serial"}}},
			// The payload of an externalSubjectId is its referredSemanticId.
			"externalSubjectId": map[string]any{
				"type": "ExternalReference",
				"keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:subject"}},
				"referredSemanticId": map[string]any{
					"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:subject:semantic"}},
				},
			},
			// {} is a supplementalSemanticId without referredSemanticId.
			"supplementalSemanticIds": []any{map[string]any{
				"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:supp"}},
			}},
		}},
	}
	if got, w := jsonOf(t, ai), jsonOf(t, want); got != w {
		t.Errorf("assetInformation\n got %s\nwant %s", got, w)
	}
}

// A submodel reference's payload holds the whole Reference as written; only
// its referredSemanticId is taken from it. Type and keys come from the rows,
// even where the payload says otherwise.
func TestSubmodelReferencePayloadGivesReferredSemanticIDOnly(t *testing.T) {
	payload := `{"type": "ExternalReference", "keys": [{"type": "Submodel", "value": "urn:stale"}],
		"referredSemanticId": ` + globalRef("urn:sm:semantic") + `}`
	shell, err := assembleShell(t, pgqtest.Rule{Match: smRefs, Rows: [][]any{{int64(3), refModel, payload}}})
	if err != nil {
		t.Fatalf("assembleAASMap: %v", err)
	}
	want := []any{map[string]any{
		"type": "ModelReference",
		"keys": []any{map[string]any{"type": "Submodel", "value": "urn:sm"}},
		"referredSemanticId": map[string]any{
			"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": "urn:sm:semantic"}},
		},
	}}
	if got, w := jsonOf(t, shell["submodels"]), jsonOf(t, want); got != w {
		t.Errorf("submodels\n got %s\nwant %s", got, w)
	}
}

// Absent values are omitted, as BaSyx omits them: an empty string, a
// thumbnail without a value, and payloads that are NULL, null, {} or [].
func TestAbsentSideValuesAreOmitted(t *testing.T) {
	for _, empty := range []any{nil, "null", "{}", "[]"} {
		shell, err := assembleShell(t,
			pgqtest.Rule{Match: assetInfo, Rows: [][]any{{int64(1), assetKindIn, "", "", nil, "image/png"}}},
			pgqtest.Rule{Match: specific, Rows: [][]any{{int64(5), "serial", "S1", empty}}},
			pgqtest.Rule{Match: extRef, Rows: [][]any{{refExternal, empty}}},
			pgqtest.Rule{Match: suppRefs, Rows: [][]any{{int64(8), refExternal, empty}}},
			pgqtest.Rule{Match: smRefs, Rows: [][]any{{int64(3), refModel, empty}}},
		)
		if err != nil {
			t.Fatalf("payload %v: assembleAASMap: %v", empty, err)
		}
		ai := shell["assetInformation"].(map[string]any)
		for _, k := range []string{"globalAssetId", "assetType", "defaultThumbnail"} {
			if _, ok := ai[k]; ok {
				t.Errorf("payload %v: assetInformation.%s = %v, want absent", empty, k, ai[k])
			}
		}
		id := ai["specificAssetIds"].([]any)[0].(map[string]any)
		if _, ok := id["semanticId"]; ok {
			t.Errorf("payload %v: semanticId set: %v", empty, id)
		}
		for _, ref := range []any{id["externalSubjectId"], id["supplementalSemanticIds"].([]any)[0], shell["submodels"].([]any)[0]} {
			if _, ok := ref.(map[string]any)["referredSemanticId"]; ok {
				t.Errorf("payload %v: referredSemanticId set: %v", empty, ref)
			}
		}
	}
}

// Without the reference rows there is no externalSubjectId and no
// supplementalSemanticIds, and without specific_asset_id rows no
// specificAssetIds. A reference row without keys is no reference.
func TestMissingSideRowsMeanAbsentAttributes(t *testing.T) {
	shell, err := assembleShell(t,
		pgqtest.Rule{Match: extRef},
		pgqtest.Rule{Match: suppKeys},
	)
	if err != nil {
		t.Fatalf("assembleAASMap: %v", err)
	}
	id := shell["assetInformation"].(map[string]any)["specificAssetIds"].([]any)[0].(map[string]any)
	if !reflect.DeepEqual(keysOf(id), []string{"name", "semanticId", "value"}) {
		t.Errorf("specificAssetId = %v, want name, value and semanticId only", id)
	}

	shell, err = assembleShell(t, pgqtest.Rule{Match: specific})
	if err != nil {
		t.Fatalf("assembleAASMap: %v", err)
	}
	if ids, ok := shell["assetInformation"].(map[string]any)["specificAssetIds"]; ok {
		t.Errorf("specificAssetIds = %v, want absent", ids)
	}
}

func keysOf(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// A payload that is not a JSON object is an error, as in BaSyx'
// parseReferencePayload; PostgreSQL only guarantees it is valid JSON.
func TestNonObjectReferencePayloadIsAnError(t *testing.T) {
	for name, rule := range map[string]pgqtest.Rule{
		"semanticId":         {Match: specific, Rows: [][]any{{int64(5), "serial", "S1", `["x"]`}}},
		"externalSubjectId":  {Match: extRef, Rows: [][]any{{refExternal, `"x"`}}},
		"supplemental":       {Match: suppRefs, Rows: [][]any{{int64(8), refExternal, `[1]`}}},
		"submodel reference": {Match: smRefs, Rows: [][]any{{int64(3), refModel, `1`}}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := assembleShell(t, rule)
			if err == nil || !strings.Contains(err.Error(), "decode reference payload") {
				t.Fatalf("assembleAASMap error = %v, want a payload decode error", err)
			}
		})
	}
}
