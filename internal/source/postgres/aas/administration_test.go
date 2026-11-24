package aas

import (
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
)

// Same mismatch as in the submodel source: aas_payload stores the
// administration as administrative_information_payload, its AAS JSON key is
// "administration", and any other key makes aas-core reject the shell.
func TestAASPayloadsUseAdministrationKey(t *testing.T) {
	admin := `{"version": "1", "revision": "2"}`
	root := map[string]any{
		"modelType":        "AssetAdministrationShell",
		"id":               "urn:example:aas:1",
		"assetInformation": map[string]any{"assetKind": "Instance", "globalAssetId": "urn:example:asset:1"},
	}
	setAASPayloads(root, aasRow{AdministrativeInformationPayload: &admin})

	if _, ok := root["administrativeInformation"]; ok {
		t.Fatalf("payload written under administrativeInformation, want administration")
	}
	shell, err := jsonization.AssetAdministrationShellFromJsonable(root)
	if err != nil {
		t.Fatalf("AssetAdministrationShellFromJsonable: %v", err)
	}
	a := shell.Administration()
	if a == nil || a.Version() == nil || *a.Version() != "1" || a.Revision() == nil || *a.Revision() != "2" {
		t.Fatalf("administration not carried over: %+v", a)
	}
}
