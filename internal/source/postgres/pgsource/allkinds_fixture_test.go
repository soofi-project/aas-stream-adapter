package pgsource

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/verification"
)

// The fixtures of TestAllKindsMatchREST (allkinds_integration_test.go). They
// live in an untagged file so that TestAllKindsFixtureIsValid runs in every
// plain `go test`, without Docker.

const (
	allKindsSM      = "urn:test:allkinds"
	allKindsSpecial = "urn:test:allkinds:special"
	allKindsProbe   = "urn:test:allkinds:probe"
	allKindsSlot    = "allkinds_replica"
)

// xsdValue is one xsd type with the value the submodel is created with and
// the value a PATCH $value changes it to. The values are valid but not
// trivial: numbers above 1e6 and with more digits than a float64 carries,
// negative numbers, temporal values with offsets and fractions.
type xsdValue struct {
	typ, create, patch string
}

var allXSDValues = []xsdValue{
	{"xs:anyURI", "https://example.com/a?b=c#d", "urn:example:changed"},
	{"xs:base64Binary", "SGVsbG8gV29ybGQ=", "AAECAwQF"},
	{"xs:boolean", "true", "false"},
	{"xs:byte", "-128", "127"},
	{"xs:date", "2024-02-29", "1999-12-31"},
	{"xs:dateTime", "2024-01-01T10:00:00.123456+02:00", "2025-06-30T23:59:59Z"},
	{"xs:decimal", "12345678901234567890.123456789012345", "-0.000000000000000001"},
	{"xs:double", "-12345678.125", "3.141592653589793238462643"},
	{"xs:duration", "P1Y2M3DT4H5M6.7S", "-PT1S"},
	{"xs:float", "1234567.5", "-0.25"},
	{"xs:gDay", "---05", "---31"},
	{"xs:gMonth", "--02", "--12"},
	{"xs:gMonthDay", "--02-29", "--12-25"},
	{"xs:gYear", "2024", "1999"},
	{"xs:gYearMonth", "2024-09", "1999-12"},
	{"xs:hexBinary", "0FB7", "DEADBEEF"},
	{"xs:int", "-2147483648", "2147483647"},
	{"xs:integer", "123456789012345678901234567890", "-1000001"},
	{"xs:long", "9223372036854775807", "-9223372036854775808"},
	{"xs:negativeInteger", "-1000001", "-1"},
	{"xs:nonNegativeInteger", "0", "1000001"},
	{"xs:nonPositiveInteger", "0", "-1000001"},
	{"xs:positiveInteger", "1000001", "1"},
	{"xs:short", "-32768", "32767"},
	{"xs:string", "Grüße, \"quoted\"\nsecond line", "changed"},
	{"xs:time", "10:00:00.5+02:00", "23:59:59"},
	{"xs:unsignedByte", "255", "0"},
	{"xs:unsignedInt", "4294967295", "1"},
	{"xs:unsignedLong", "18446744073709551615", "1000001"},
	{"xs:unsignedShort", "65535", "0"},
}

// propIDShort is the idShort of the Property of an xsd type: P_dateTime.
func propIDShort(typ string) string { return "P_" + strings.TrimPrefix(typ, "xs:") }

// ---- fixture builders ------------------------------------------------------

func akKey(typ, value string) map[string]any { return map[string]any{"type": typ, "value": value} }

func akRef(typ string, keys ...map[string]any) map[string]any {
	ks := make([]any, len(keys))
	for i, k := range keys {
		ks[i] = k
	}
	return map[string]any{"type": typ, "keys": ks}
}

func akExt(value string) map[string]any {
	return akRef("ExternalReference", akKey("GlobalReference", value))
}

func akLangs(pairs ...string) []any {
	var out []any
	for i := 0; i+1 < len(pairs); i += 2 {
		out = append(out, map[string]any{"language": pairs[i], "text": pairs[i+1]})
	}
	return out
}

func akProp(idShort, valueType, value string) map[string]any {
	return map[string]any{"modelType": "Property", "idShort": idShort, "valueType": valueType, "value": value}
}

func akRange(idShort, valueType, min, max string) map[string]any {
	m := map[string]any{"modelType": "Range", "idShort": idShort, "valueType": valueType}
	if min != "" {
		m["min"] = min
	}
	if max != "" {
		m["max"] = max
	}
	return m
}

func akColl(idShort string, children ...any) map[string]any {
	return map[string]any{"modelType": "SubmodelElementCollection", "idShort": idShort, "value": children}
}

// akEDS is an IEC 61360 embedded data specification.
func akEDS(name string) []any {
	return []any{map[string]any{
		"dataSpecification": akExt("https://admin-shell.io/DataSpecificationTemplates/DataSpecificationIEC61360/3/0"),
		"dataSpecificationContent": map[string]any{
			"modelType":     "DataSpecificationIec61360",
			"preferredName": akLangs("en", name, "de", name+" (de)"),
		},
	}}
}

// akReferredSem is a semanticId with a referredSemanticId. BaSyx Go keeps
// that only in the reference's JSONB payload, not in the key tables.
func akReferredSem(tag string) map[string]any {
	ref := akModelRef(akKey("ConceptDescription", "urn:cd:"+tag))
	ref["referredSemanticId"] = akExt("urn:referred:" + tag)
	return ref
}

// withAllMetadata fills every payload column of an element: semanticId (with
// a referredSemanticId), supplementalSemanticIds, qualifiers, description,
// displayName, extensions, embeddedDataSpecifications and category.
func withAllMetadata(m map[string]any, tag string) map[string]any {
	m["category"] = "PARAMETER"
	m["semanticId"] = akReferredSem(tag)
	m["supplementalSemanticIds"] = []any{akExt("urn:supp:" + tag + ":1"), akExt("urn:supp:" + tag + ":2")}
	m["qualifiers"] = []any{
		map[string]any{"type": "q:" + tag, "valueType": "xs:int", "value": "5", "kind": "ConceptQualifier"},
		map[string]any{"type": "q2:" + tag, "valueType": "xs:string", "value": "x", "valueId": akExt("urn:qv:" + tag)},
	}
	m["description"] = akLangs("en", "desc "+tag, "de", "Beschreibung "+tag)
	m["displayName"] = akLangs("en", "Name "+tag)
	m["extensions"] = []any{map[string]any{"name": "ext:" + tag, "valueType": "xs:string", "value": "e"}}
	m["embeddedDataSpecifications"] = akEDS(tag)
	return m
}

func akModelRef(keys ...map[string]any) map[string]any { return akRef("ModelReference", keys...) }

// smRef is a ModelReference to an element of the all-kinds submodel.
func smRef(idShort string) map[string]any {
	return akModelRef(akKey("Submodel", allKindsSM), akKey("Property", idShort))
}

// allKindsElements is every element kind, the NULL and empty variants, and
// one Property per xsd type.
func allKindsElements() []any {
	var els []any
	for _, v := range allXSDValues {
		p := akProp(propIDShort(v.typ), v.typ, v.create)
		if v.typ == "xs:string" {
			// Every payload column once, here on a top-level element and
			// on StmtInner on a nested one.
			p = withAllMetadata(p, "string")
		}
		els = append(els, p)
	}

	els = append(els,
		// NULL and empty variants.
		map[string]any{"modelType": "Property", "idShort": "PropNoValue", "valueType": "xs:int"},
		akRange("RangeMinOnly", "xs:int", "5", ""),
		map[string]any{"modelType": "Range", "idShort": "RangeEmptyString", "valueType": "xs:string", "min": "", "max": "z"},
		map[string]any{"modelType": "File", "idShort": "FileNoValue", "contentType": "text/plain"},
		map[string]any{"modelType": "Blob", "idShort": "BlobNoValue", "contentType": "application/octet-stream"},
		map[string]any{"modelType": "MultiLanguageProperty", "idShort": "MLPNoValue"},
		map[string]any{"modelType": "Entity", "idShort": "EntityNoGlobalAssetId", "entityType": "CoManagedEntity"},
		map[string]any{"modelType": "ReferenceElement", "idShort": "RefNoValue"},
		map[string]any{"modelType": "BasicEventElement", "idShort": "BEENoTopic",
			"observed": smRef("P_int"), "direction": "input", "state": "off"},

		// MultiLanguageProperty with three languages and a valueId.
		map[string]any{"modelType": "MultiLanguageProperty", "idShort": "MLP",
			"value": akLangs("en", "Hello", "de", "Hallo", "fr", "Bonjour"), "valueId": akExt("urn:mlp:value")},
		// Property with a valueId, kept in property_element_payload apart from the value.
		map[string]any{"modelType": "Property", "idShort": "PropValueID", "valueType": "xs:string",
			"value": "coded", "valueId": akExt("urn:prop:value")},

		// Ranges, numeric and temporal.
		akRange("RangeNum", "xs:double", "-1.5", "1000000.25"),
		akRange("RangeTemporal", "xs:dateTime", "2024-01-01T10:00:00+02:00", "2024-01-02T10:00:00.5Z"),

		// File and Blob with content.
		map[string]any{"modelType": "File", "idShort": "File", "contentType": "application/pdf", "value": "https://example.com/doc.pdf"},
		map[string]any{"modelType": "Blob", "idShort": "Blob", "contentType": "application/octet-stream", "value": "AAECAwQFBgc="},

		// ReferenceElements, model and external.
		map[string]any{"modelType": "ReferenceElement", "idShort": "RefModel", "value": smRef("P_string")},
		map[string]any{"modelType": "ReferenceElement", "idShort": "RefExternal",
			"value": akRef("ExternalReference", akKey("GlobalReference", "urn:ext:1"), akKey("FragmentReference", "frag"))},

		// Relationships.
		map[string]any{"modelType": "RelationshipElement", "idShort": "Rel",
			"first": smRef("P_int"), "second": smRef("P_long")},
		map[string]any{"modelType": "AnnotatedRelationshipElement", "idShort": "ARE",
			"first": smRef("P_int"), "second": akExt("urn:ext:second"),
			"annotations": []any{
				akProp("AnnInt", "xs:int", "42"),
				map[string]any{"modelType": "MultiLanguageProperty", "idShort": "AnnMLP", "value": akLangs("en", "note")},
			}},

		// Entities with statements and specificAssetIds.
		map[string]any{"modelType": "Entity", "idShort": "EntitySelf", "entityType": "SelfManagedEntity",
			"globalAssetId":           "urn:asset:self",
			"description":             akLangs("en", "entity"),
			"semanticId":              akExt("urn:sem:entity"),
			"supplementalSemanticIds": []any{akExt("urn:supp:entity")},
			"statements": []any{
				akProp("StmtProp", "xs:double", "1000001.5"),
				akColl("StmtColl", withAllMetadata(akProp("StmtInner", "xs:string", "inner"), "stmt")),
			}},
		// The SDK checks AASd-014 as "exactly one of globalAssetId and
		// specificAssetIds" for a self-managed entity, hence two entities.
		map[string]any{"modelType": "Entity", "idShort": "EntitySpecific", "entityType": "SelfManagedEntity",
			"specificAssetIds": []any{
				map[string]any{"name": "serial", "value": "SN-1000001", "externalSubjectId": akExt("urn:subject:1")},
				map[string]any{"name": "batch", "value": "B-7", "semanticId": akExt("urn:sem:batch")},
			}},
		map[string]any{"modelType": "Entity", "idShort": "EntityCo", "entityType": "CoManagedEntity",
			"statements": []any{akProp("CoStmt", "xs:boolean", "false")}},

		// SubmodelElementLists.
		map[string]any{"modelType": "SubmodelElementList", "idShort": "ListTyped",
			"orderRelevant": false, "typeValueListElement": "Property", "valueTypeListElement": "xs:int",
			"semanticIdListElement":   akExt("urn:list:item"),
			"semanticId":              akExt("urn:sem:list"),
			"supplementalSemanticIds": []any{akExt("urn:supp:list")},
			"value": []any{
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "3"},
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "1", "semanticId": akExt("urn:list:item")},
				map[string]any{"modelType": "Property", "valueType": "xs:int", "value": "2"},
			}},
		map[string]any{"modelType": "SubmodelElementList", "idShort": "ListOfColl",
			"typeValueListElement": "SubmodelElementCollection",
			"value": []any{
				map[string]any{"modelType": "SubmodelElementCollection", "value": []any{akProp("ItemA", "xs:string", "a")}},
				map[string]any{"modelType": "SubmodelElementCollection", "value": []any{akProp("ItemB", "xs:string", "b")}},
			}},

		// A collection three levels deep.
		akColl("Nested",
			akProp("N1a", "xs:string", "1a"),
			akProp("N1b", "xs:string", "1b"),
			map[string]any{"modelType": "SubmodelElementCollection", "idShort": "L2",
				"qualifiers": []any{map[string]any{"type": "q:l2", "valueType": "xs:string", "value": "l2"}},
				"value": []any{
					akProp("N2", "xs:int", "2"),
					akColl("L3", akProp("N3", "xs:dateTime", "2024-05-05T05:05:05.5+05:00")),
				}},
		),

		// Operation with in, out and inout variables.
		map[string]any{"modelType": "Operation", "idShort": "Op",
			"inputVariables":    []any{map[string]any{"value": akProp("OpIn", "xs:int", "1")}},
			"outputVariables":   []any{map[string]any{"value": akProp("OpOut", "xs:string", "out")}},
			"inoutputVariables": []any{map[string]any{"value": akColl("OpInOut", akProp("OpInOutP", "xs:double", "2.5"))}},
		},

		map[string]any{"modelType": "Capability", "idShort": "Cap", "semanticId": akExt("urn:cap")},

		// A BasicEventElement with every attribute.
		map[string]any{"modelType": "BasicEventElement", "idShort": "BEE",
			"observed": smRef("P_string"), "direction": "output", "state": "on",
			"messageTopic": "topic/allkinds", "messageBroker": akModelRef(akKey("Submodel", allKindsSM)),
			"lastUpdate": "2024-01-01T10:00:00.5Z", "minInterval": "PT1S", "maxInterval": "P1DT2H"},
	)
	return els
}

// allKindsSubmodel is the main fixture: a submodel with every
// submodel-level attribute and every element kind.
func allKindsSubmodel() map[string]any {
	return map[string]any{
		"modelType": "Submodel", "id": allKindsSM, "idShort": "AllKinds", "kind": "Instance",
		"category": "CONSTANT",
		"administration": map[string]any{
			"version": "1", "revision": "2", "creator": akExt("urn:creator"), "templateId": "urn:template:allkinds",
		},
		"semanticId":              akReferredSem("submodel"),
		"supplementalSemanticIds": []any{akExt("urn:supp:submodel")},
		"description":             akLangs("en", "all kinds", "de", "alle Arten"),
		"displayName":             akLangs("en", "All Kinds"),
		"qualifiers": []any{map[string]any{
			"type": "q:sm", "valueType": "xs:dateTime", "value": "2024-01-01T00:00:00Z", "kind": "ValueQualifier",
		}},
		"extensions":                 []any{map[string]any{"name": "ext:sm", "valueType": "xs:int", "value": "7", "refersTo": []any{smRef("P_int")}}},
		"embeddedDataSpecifications": akEDS("submodel"),
		"submodelElements":           allKindsElements(),
	}
}

// allKindsPutSubmodel is the main fixture as the PUT step sends it: changed
// values, two collection children swapped, one element added, one removed.
func allKindsPutSubmodel() map[string]any {
	sm := allKindsSubmodel()
	els := sm["submodelElements"].([]any)
	kept := els[:0]
	for _, e := range els {
		m := e.(map[string]any)
		switch m["idShort"] {
		case "Cap":
			continue // removed
		case "P_string":
			m["value"] = "after put"
		case "MLP":
			m["value"] = akLangs("en", "Hello again", "es", "Hola")
		case "Nested":
			v := m["value"].([]any)
			v[0], v[1] = v[1], v[0] // N1a and N1b swap positions
		case "EntitySelf":
			m["statements"] = []any{akProp("StmtProp", "xs:double", "-2.5")}
		}
		kept = append(kept, e)
	}
	sm["submodelElements"] = append(kept, akProp("Added", "xs:integer", "-1000000000000000000000"))
	return sm
}

// specialSubmodel holds the floating-point specials. They are in a submodel
// of their own so a BaSyx that rejects one of them does not take the main
// fixture down with it.
func specialSubmodel() map[string]any {
	return map[string]any{
		"modelType": "Submodel", "id": allKindsSpecial, "idShort": "Special",
		"submodelElements": []any{
			akProp("DoubleINF", "xs:double", "INF"),
			akProp("DoubleNegINF", "xs:double", "-INF"),
			akProp("DoubleNaN", "xs:double", "NaN"),
			akProp("FloatINF", "xs:float", "INF"),
			akProp("FloatNaN", "xs:float", "NaN"),
			akProp("DoubleExp", "xs:double", "1.5E300"),
		},
	}
}

// jsonRoundTrip returns v as encoding/json decodes it, so both sides of a
// comparison carry the same Go types.
func jsonRoundTrip(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestAllKindsFixtureIsValid checks the fixtures against the AAS meta-model
// without Docker: the Docker run is scarce, and a fixture BaSyx rejects with
// a 400 would waste it.
func TestAllKindsFixtureIsValid(t *testing.T) {
	var patched []any
	for _, v := range allXSDValues {
		patched = append(patched, akProp(propIDShort(v.typ), v.typ, v.patch))
	}
	for name, sm := range map[string]map[string]any{
		"main": allKindsSubmodel(), "put": allKindsPutSubmodel(), "special": specialSubmodel(),
		"patch values": {"modelType": "Submodel", "id": "urn:test:patched", "submodelElements": patched},
	} {
		t.Run(name, func(t *testing.T) {
			parsed, err := jsonization.SubmodelFromJsonable(jsonRoundTrip(t, sm))
			if err != nil {
				t.Fatalf("fixture does not parse: %v", err)
			}
			verification.Verify(parsed, func(e *verification.VerificationError) bool {
				t.Errorf("%s: %s", e.PathString(), e.Message)
				return false
			})
		})
	}
}
