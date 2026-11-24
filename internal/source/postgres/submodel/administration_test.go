package submodel

import (
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
)

// The administration of a submodel is stored in
// submodel_payload.administrative_information_payload, but its AAS JSON key
// is "administration". Under any other key aas-core rejects the submodel
// ("Unexpected property: administrativeInformation"): the live read fell back
// to an id-only stub, the replica engine stops at the commit.
func TestSubmodelPayloadsUseAdministrationKey(t *testing.T) {
	admin := `{"version": "3", "revision": "0"}`
	root := map[string]any{"modelType": "Submodel", "id": "urn:example:sm:1"}
	setSubmodelPayloads(root, submodelRow{AdministrativeInformationPayload: &admin})

	if _, ok := root["administrativeInformation"]; ok {
		t.Fatalf("payload written under administrativeInformation, want administration")
	}
	sm, err := jsonization.SubmodelFromJsonable(root)
	if err != nil {
		t.Fatalf("SubmodelFromJsonable: %v", err)
	}
	a := sm.Administration()
	if a == nil || a.Version() == nil || *a.Version() != "3" || a.Revision() == nil || *a.Revision() != "0" {
		t.Fatalf("administration not carried over: %+v", a)
	}
}
