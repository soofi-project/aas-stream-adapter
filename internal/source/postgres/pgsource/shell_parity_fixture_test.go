package pgsource

import (
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/verification"
)

// The fixtures of TestShellMatchesREST (shell_parity_integration_test.go).
// They live in an untagged file so that TestShellFixtureIsValid runs in every
// plain `go test`, without Docker.

const (
	shellParityID   = "urn:test:shell:parity"
	shellParitySlot = "shell_parity"
	shellParitySM1  = "urn:test:shell:parity:sm1"
	shellParitySM2  = "urn:test:shell:parity:sm2"
	shellParitySM3  = "urn:test:shell:parity:sm3"
)

func spKey(typ, value string) map[string]any { return map[string]any{"type": typ, "value": value} }

func spExternalRef(value string) map[string]any {
	return map[string]any{"type": "ExternalReference", "keys": []any{spKey("GlobalReference", value)}}
}

// spSubmodelRef is a ModelReference to a submodel, with referredSemanticId
// set when semantic is not empty.
func spSubmodelRef(smID, semantic string) map[string]any {
	ref := map[string]any{"type": "ModelReference", "keys": []any{spKey("Submodel", smID)}}
	if semantic != "" {
		ref["referredSemanticId"] = spExternalRef(semantic)
	}
	return ref
}

// shellParitySpecificAssetIDs covers every attribute of a SpecificAssetId:
// one with an externalSubjectId whose own referredSemanticId is set, one with
// a semanticId and two supplementalSemanticIds (one of them with a
// referredSemanticId), and a bare one.
func shellParitySpecificAssetIDs() []any {
	ext := spExternalRef("urn:test:subject")
	ext["referredSemanticId"] = spExternalRef("urn:test:subject:semantic")
	supp2 := spExternalRef("urn:test:supp:2")
	supp2["referredSemanticId"] = spExternalRef("urn:test:supp:2:semantic")
	return []any{
		map[string]any{"name": "serialNumber", "value": "SN-4711", "externalSubjectId": ext},
		map[string]any{
			"name": "partNumber", "value": "PN-0815",
			"semanticId":              spExternalRef("urn:test:partNumber"),
			"supplementalSemanticIds": []any{spExternalRef("urn:test:supp:1"), supp2},
		},
		map[string]any{"name": "batch", "value": "B-1"},
	}
}

func shellParityAssetInformation(specificAssetIDs []any) map[string]any {
	return map[string]any{
		"assetKind":        "Instance",
		"globalAssetId":    "urn:test:asset:parity",
		"assetType":        "urn:test:assetType",
		"specificAssetIds": specificAssetIDs,
		"defaultThumbnail": map[string]any{"path": "https://example.org/thumb.png", "contentType": "image/png"},
	}
}

// shellParityShell is the shell TestShellMatchesREST creates: every optional
// attribute of a shell and of its assetInformation set, and two submodel
// references, one with a referredSemanticId.
func shellParityShell() map[string]any {
	return map[string]any{
		"modelType":   "AssetAdministrationShell",
		"id":          shellParityID,
		"idShort":     "ParityShell",
		"category":    "PARAMETER",
		"description": []any{map[string]any{"language": "en", "text": "A shell with every attribute"}},
		"displayName": []any{map[string]any{"language": "de", "text": "Paritätsschale"}},
		"administration": map[string]any{
			"version": "1", "revision": "2", "templateId": "urn:test:template",
		},
		"derivedFrom": map[string]any{
			"type": "ModelReference",
			"keys": []any{spKey("AssetAdministrationShell", "urn:test:shell:base")},
		},
		"extensions":       []any{map[string]any{"name": "origin", "valueType": "xs:string", "value": "parity"}},
		"assetInformation": shellParityAssetInformation(shellParitySpecificAssetIDs()),
		"submodels": []any{
			spSubmodelRef(shellParitySM1, "urn:test:sm1:semantic"),
			spSubmodelRef(shellParitySM2, ""),
		},
	}
}

// shellParityChangedSpecificAssetIDs is the asset-information PUT's list:
// the first entry's value changed, the bare one removed, a new one added.
func shellParityChangedSpecificAssetIDs() []any {
	ids := shellParitySpecificAssetIDs()
	ids[0].(map[string]any)["value"] = "SN-4712"
	return []any{ids[0], ids[1], map[string]any{"name": "lot", "value": "L-9", "semanticId": spExternalRef("urn:test:lot")}}
}

func TestShellFixtureIsValid(t *testing.T) {
	put := shellParityShell()
	put["assetInformation"] = shellParityAssetInformation(shellParityChangedSpecificAssetIDs())
	for name, shell := range map[string]map[string]any{"create": shellParityShell(), "asset information put": put} {
		t.Run(name, func(t *testing.T) {
			parsed, err := jsonization.AssetAdministrationShellFromJsonable(jsonRoundTrip(t, shell))
			if err != nil {
				t.Fatalf("fixture does not parse: %v", err)
			}
			verification.Verify(parsed, func(e *verification.VerificationError) bool {
				t.Errorf("%s: %s", e.PathString(), e.Message)
				return false
			})
		})
	}
	ref, err := jsonization.ReferenceFromJsonable(jsonRoundTrip(t, spSubmodelRef(shellParitySM3, "urn:test:sm3:semantic")))
	if err != nil {
		t.Fatalf("submodel reference does not parse: %v", err)
	}
	verification.Verify(ref, func(e *verification.VerificationError) bool {
		t.Errorf("submodel reference: %s: %s", e.PathString(), e.Message)
		return false
	})
}
