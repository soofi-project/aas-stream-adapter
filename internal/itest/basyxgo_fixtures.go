//go:build integration

package itest

// AAS v3 JSON fixtures for BaSyx Go, built as maps so a test can tweak a field
// (idShort, value) before sending it. They are deliberately minimal: enough
// for every gate operation to write the rows the replica has to apply, and no
// more, so a failing apply points at the operation rather than at a fixture.

// GoProperty is a string Property with the given value.
func GoProperty(idShort, value string) map[string]any {
	return map[string]any{
		"modelType": "Property",
		"idShort":   idShort,
		"valueType": "xs:string",
		"value":     value,
	}
}

// GoCollection is a SubmodelElementCollection holding one string Property per
// child idShort, each with the value "v-<idShort>".
func GoCollection(idShort string, children ...string) map[string]any {
	value := make([]any, 0, len(children))
	for _, c := range children {
		value = append(value, GoProperty(c, "v-"+c))
	}
	return map[string]any{
		"modelType": "SubmodelElementCollection",
		"idShort":   idShort,
		"value":     value,
	}
}

// GoSubmodelWithCollection is a submodel with one top-level collection of
// the given children plus a top-level sibling Property "top".
func GoSubmodelWithCollection(id, collIDShort string, children ...string) map[string]any {
	return map[string]any{
		"modelType": "Submodel",
		"id":        id,
		"idShort":   "itestSubmodel",
		"submodelElements": []any{
			GoCollection(collIDShort, children...),
			GoProperty("top", "t0"),
		},
	}
}

// GoShell is a minimal AssetAdministrationShell.
func GoShell(id string) map[string]any {
	return map[string]any{
		"modelType": "AssetAdministrationShell",
		"id":        id,
		"idShort":   "itestShell",
		"assetInformation": map[string]any{
			"assetKind":     "Instance",
			"globalAssetId": id + ":asset",
		},
	}
}

// GoConceptDescription is a minimal ConceptDescription.
func GoConceptDescription(id string) map[string]any {
	return map[string]any{
		"modelType": "ConceptDescription",
		"id":        id,
		"idShort":   "itestCD",
	}
}
