package submodel

import (
	"context"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// xsdTypeName must map the BaSyx-Go integer `value_type` (which is the
// aas-go-sdk DataTypeDefXSD enum, 0-based iota) to the spec xsd string.
// The regression this guards against: an off-by-one that started the switch
// at 1 and silently mislabelled boolean/date/double/... and dropped hexBinary.
func TestXsdTypeName(t *testing.T) {
	cases := []struct {
		in   int
		want string
	}{
		{0, "xs:anyURI"},
		{1, "xs:base64Binary"},
		{2, "xs:boolean"},
		{3, "xs:byte"},
		{4, "xs:date"},
		{5, "xs:dateTime"},
		{6, "xs:decimal"},
		{7, "xs:double"},
		{8, "xs:duration"},
		{9, "xs:float"},
		{10, "xs:gDay"},
		{11, "xs:gMonth"},
		{12, "xs:gMonthDay"},
		{13, "xs:gYear"},
		{14, "xs:gYearMonth"},
		{15, "xs:hexBinary"},
		{16, "xs:int"}, // empirical anchor against a live BaSyx Go schema
		{17, "xs:integer"},
		{18, "xs:long"},
		{19, "xs:negativeInteger"},
		{20, "xs:nonNegativeInteger"},
		{21, "xs:nonPositiveInteger"},
		{22, "xs:positiveInteger"},
		{23, "xs:short"},
		{24, "xs:string"},
		{25, "xs:time"},
		{26, "xs:unsignedByte"},
		{27, "xs:unsignedInt"},
		{28, "xs:unsignedLong"},
		{29, "xs:unsignedShort"},
	}
	for _, c := range cases {
		if got := xsdTypeName(c.in); got != c.want {
			t.Errorf("xsdTypeName(%d) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestXsdTypeNameOutOfRangeDefaultsToString(t *testing.T) {
	for _, in := range []int{-1, 30, 999} {
		if got := xsdTypeName(in); got != "xs:string" {
			t.Errorf("xsdTypeName(%d) = %q, want fallback xs:string", in, got)
		}
	}
}

// aasSubmodelElementsTypeName maps the BaSyx-Go integer
// `type_value_list_element` (the aas-go-sdk AASSubmodelElements enum, 0-based
// iota) to the spec element-type string used by typeValueListElement.
func TestAasSubmodelElementsTypeName(t *testing.T) {
	cases := []struct {
		in   int
		want string
	}{
		{0, "AnnotatedRelationshipElement"},
		{1, "BasicEventElement"},
		{2, "Blob"},
		{3, "Capability"},
		{5, "Entity"},
		{7, "File"},
		{8, "MultiLanguageProperty"},
		{9, "Operation"},
		{10, "Property"},
		{11, "Range"},
		{12, "ReferenceElement"},
		{13, "RelationshipElement"},
		{15, "SubmodelElementList"},
		{16, "SubmodelElementCollection"},
	}
	for _, c := range cases {
		if got := aasSubmodelElementsTypeName(c.in); got != c.want {
			t.Errorf("aasSubmodelElementsTypeName(%d) = %q, want %q", c.in, got, c.want)
		}
	}
}

// Reference key `type` is stored by BaSyx Go as int(aastypes.KeyTypes), not as
// a string. keyTypeName maps it to the spec KeyTypes literal. Guards the bug
// where the column was scanned straight into a Go string (a scan error that
// degraded every object carrying a semanticId to id-only).
func TestKeyTypeName(t *testing.T) {
	cases := []struct {
		in   int
		want string
	}{
		{0, "AnnotatedRelationshipElement"},
		{1, "AssetAdministrationShell"},
		{5, "ConceptDescription"},
		{11, "GlobalReference"},
		{15, "Property"},
		{20, "Submodel"},
		{21, "SubmodelElement"},
		{23, "SubmodelElementList"},
	}
	for _, c := range cases {
		if got := keyTypeName(c.in); got != c.want {
			t.Errorf("keyTypeName(%d) = %q, want %q", c.in, got, c.want)
		}
	}
}

// A SubmodelElementList map assembled the way reconstruct.go builds it must be
// accepted by the SDK's jsonization. typeValueListElement is an
// AASSubmodelElements literal (e.g. "Property"), NOT an xsd type; feeding an
// xsd type there makes SubmodelFromJsonable fail, which is exactly the bug that
// dropped whole submodels into the id-only fallback.
func TestSubmodelElementListMapIsSpecValid(t *testing.T) {
	list := map[string]any{
		"idShort":              "myList",
		"modelType":            "SubmodelElementList",
		"orderRelevant":        true,
		"typeValueListElement": aasSubmodelElementsTypeName(10), // Property
		"valueTypeListElement": xsdTypeName(2),                  // xs:boolean
		"value": []any{
			map[string]any{
				"modelType": "Property",
				"valueType": xsdTypeName(2), // xs:boolean
				"value":     "true",
			},
		},
	}
	sm := map[string]any{
		"modelType":        "Submodel",
		"id":               "https://example.com/sm/1",
		"submodelElements": []any{list},
	}

	got, err := jsonization.SubmodelFromJsonable(sm)
	if err != nil {
		t.Fatalf("SubmodelFromJsonable rejected a valid SubmodelElementList map: %v", err)
	}
	elems := got.SubmodelElements()
	if len(elems) != 1 {
		t.Fatalf("expected 1 submodel element, got %d", len(elems))
	}
}

// Negative control: putting an xsd type into typeValueListElement (the old
// buggy behaviour) must be rejected by jsonization — documents why the fix
// matters.
func TestSubmodelElementListRejectsXsdTypeValue(t *testing.T) {
	list := map[string]any{
		"idShort":              "myList",
		"modelType":            "SubmodelElementList",
		"typeValueListElement": "xs:int", // wrong: an xsd type, not an element type
		"value":                []any{},
	}
	sm := map[string]any{
		"modelType":        "Submodel",
		"id":               "https://example.com/sm/1",
		"submodelElements": []any{list},
	}

	if _, err := jsonization.SubmodelFromJsonable(sm); err == nil {
		t.Fatal("expected jsonization to reject an xsd type in typeValueListElement, got nil error")
	}
}

// TestFillMultiLanguagePropertySkipsTheReadBackForAnEstablishedSet. The nil
// pool *is* the assertion: where the commit's own rows form a complete set they
// are the value, and the read-back — the thing that can return a later
// commit's text — must not happen at all. A query against a nil pool panics,
// so a reconstruction that still reads back fails loudly here.
func TestFillMultiLanguagePropertySkipsTheReadBackForAnEstablishedSet(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{
		mlpChange(cdc.Delete, "8", "de", "alt"),
		mlpChange(cdc.Insert, "8", "de", "neu"),
		mlpChange(cdc.Insert, "8", "en", "new"),
	})
	elem := map[string]any{}

	if err := fillMultiLanguageProperty(context.Background(), nil, 8, elem, overlay); err != nil {
		t.Fatalf("fillMultiLanguageProperty: %v", err)
	}

	values, ok := elem["value"].([]any)
	if !ok || len(values) != 2 {
		t.Fatalf("value = %v, want the commit's two language entries", elem["value"])
	}
	first, _ := values[0].(map[string]any)
	if first["language"] != "de" || first["text"] != "neu" {
		t.Errorf("first value = %v, want de/neu", first)
	}
}

// TestFillMultiLanguagePropertyOmitsAClearedValue: a commit that wiped the
// element's rows and inserted none left no value, and the attribute is omitted
// rather than reinstated from a read-back.
func TestFillMultiLanguagePropertyOmitsAClearedValue(t *testing.T) {
	overlay := newWalOverlay([]cdc.Change{mlpChange(cdc.Delete, "8", "de", "alt")})
	elem := map[string]any{}

	if err := fillMultiLanguageProperty(context.Background(), nil, 8, elem, overlay); err != nil {
		t.Fatalf("fillMultiLanguageProperty: %v", err)
	}
	if _, present := elem["value"]; present {
		t.Errorf("value = %v, want omitted — this commit cleared it", elem["value"])
	}
}
