package basyx

import "testing"

// eq discards the error: these tests only assert the boolean outcome.
func eq(kind string, remote, local []byte) bool {
	equal, _ := equalEntity(kind, remote, local)
	return equal
}

func TestEqualEntity_ShellKeyOrderIrrelevant(t *testing.T) {
	local := []byte(`{"id":"https://example.com/aas/1","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"},"idShort":"Shell1"}`)
	remote := []byte(`{"idShort":"Shell1","assetInformation":{"assetKind":"Instance"},"modelType":"AssetAdministrationShell","id":"https://example.com/aas/1"}`)
	if !eq(EntityShell, remote, local) {
		t.Fatal("semantically identical shells with different key order must compare equal")
	}
}

func TestEqualEntity_ShellDifferentContent(t *testing.T) {
	local := []byte(`{"id":"https://example.com/aas/1","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"},"idShort":"Shell1"}`)
	remote := []byte(`{"id":"https://example.com/aas/1","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"},"idShort":"Renamed"}`)
	if eq(EntityShell, remote, local) {
		t.Fatal("shells with different idShort must not compare equal")
	}
}

func TestEqualEntity_Submodel(t *testing.T) {
	local := []byte(`{"id":"https://example.com/sm/1","modelType":"Submodel","submodelElements":[{"modelType":"Property","idShort":"temp","valueType":"xs:double","value":"21.5"}]}`)
	remote := []byte(`{"modelType":"Submodel","submodelElements":[{"value":"21.5","valueType":"xs:double","idShort":"temp","modelType":"Property"}],"id":"https://example.com/sm/1"}`)
	if !eq(EntitySubmodel, remote, local) {
		t.Fatal("identical submodels must compare equal")
	}
	other := []byte(`{"id":"https://example.com/sm/1","modelType":"Submodel","submodelElements":[{"modelType":"Property","idShort":"temp","valueType":"xs:double","value":"22.0"}]}`)
	if eq(EntitySubmodel, other, local) {
		t.Fatal("submodels with different property values must not compare equal")
	}
}

func TestEqualEntity_ConceptDescription(t *testing.T) {
	local := []byte(`{"id":"https://example.com/cd/1","modelType":"ConceptDescription","idShort":"CD1"}`)
	remote := []byte(`{"idShort":"CD1","id":"https://example.com/cd/1","modelType":"ConceptDescription"}`)
	if !eq(EntityConceptDescription, remote, local) {
		t.Fatal("identical concept descriptions must compare equal")
	}
}

func TestEqualEntity_SubmodelElementPolymorphic(t *testing.T) {
	local := []byte(`{"modelType":"Property","idShort":"temp","valueType":"xs:double","value":"21.5"}`)
	remote := []byte(`{"value":"21.5","idShort":"temp","valueType":"xs:double","modelType":"Property"}`)
	if !eq(EntitySubmodelElement, remote, local) {
		t.Fatal("identical properties must compare equal")
	}

	coll := []byte(`{"modelType":"SubmodelElementCollection","idShort":"c","value":[{"modelType":"Property","idShort":"temp","valueType":"xs:double","value":"21.5"}]}`)
	collReordered := []byte(`{"idShort":"c","value":[{"idShort":"temp","value":"21.5","modelType":"Property","valueType":"xs:double"}],"modelType":"SubmodelElementCollection"}`)
	if !eq(EntitySubmodelElement, collReordered, coll) {
		t.Fatal("identical collections must compare equal")
	}
	if eq(EntitySubmodelElement, coll, local) {
		t.Fatal("collection vs property must not compare equal")
	}
}

func TestEqualEntity_FailOpen(t *testing.T) {
	valid := []byte(`{"id":"https://example.com/aas/1","modelType":"AssetAdministrationShell","assetInformation":{"assetKind":"Instance"}}`)
	cases := map[string][]byte{
		"invalid JSON":     []byte(`{not json`),
		"non-AAS document": []byte(`{"foo":"bar"}`),
		"JSON array":       []byte(`[1,2,3]`),
	}
	for name, remote := range cases {
		equal, err := equalEntity(EntityShell, remote, valid)
		if equal {
			t.Errorf("%s as remote must yield false (fail open)", name)
		}
		if err == nil {
			t.Errorf("%s as remote must yield a non-nil error", name)
		}
	}
	equal, err := equalEntity("unknown-kind", valid, valid)
	if equal || err == nil {
		t.Error("unknown entity kind must yield false plus error (fail open)")
	}
}
