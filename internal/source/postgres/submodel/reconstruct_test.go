package submodel

import (
	"testing"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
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
		if got, err := xsdTypeName(c.in); err != nil || got != c.want {
			t.Errorf("xsdTypeName(%d) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

// An out-of-range value used to fall back to xs:string; it is an error now.
func TestXsdTypeNameOutOfRangeIsAnError(t *testing.T) {
	for _, in := range []int{-1, 30, 999} {
		if got, err := xsdTypeName(in); err == nil {
			t.Errorf("xsdTypeName(%d) = %q, want an error", in, got)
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
		if got, err := aasSubmodelElementsTypeName(c.in); err != nil || got != c.want {
			t.Errorf("aasSubmodelElementsTypeName(%d) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

// Reference key `type` is stored by BaSyx Go as int(aastypes.KeyTypes), not as
// a string. keyTypeName maps it to the spec KeyTypes literal. Guards the bug
// where the column was scanned straight into a Go string (a scan error on every
// object carrying a semanticId; today that stops the replica engine).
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
		if got, err := keyTypeName(c.in); err != nil || got != c.want {
			t.Errorf("keyTypeName(%d) = %q, %v; want %q", c.in, got, err, c.want)
		}
	}
}

// A SubmodelElementList map assembled the way reconstruct.go builds it must be
// accepted by the SDK's jsonization. typeValueListElement is an
// AASSubmodelElements literal (e.g. "Property"), NOT an xsd type; feeding an
// xsd type there makes SubmodelFromJsonable fail, and the replica engine stops
// at that commit.
func TestSubmodelElementListMapIsSpecValid(t *testing.T) {
	lit := func(s string, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	list := map[string]any{
		"idShort":              "myList",
		"modelType":            "SubmodelElementList",
		"orderRelevant":        true,
		"typeValueListElement": lit(aasSubmodelElementsTypeName(10)), // Property
		"valueTypeListElement": lit(xsdTypeName(2)),                  // xs:boolean
		"value": []any{
			map[string]any{
				"modelType": "Property",
				"valueType": lit(xsdTypeName(2)), // xs:boolean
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

// BaSyx Go stores a Blob's base64 text in the bytea column. The event must
// carry that value once encoded, not the stored text encoded again.
func TestBlobValue(t *testing.T) {
	cases := []struct {
		name, stored, want string
	}{
		{"padded base64", "AAECAwQFBgc=", "AAECAwQFBgc="},
		{"base64url without padding", "AAECAwQFBgc", "AAECAwQFBgc="},
		{"url alphabet", "-_8", "+/8="},
		{"not base64 falls back to the bytes", "a*b", "YSpi"},
		{"empty", "", ""},
	}
	for _, c := range cases {
		if got := blobValue([]byte(c.stored)); got != c.want {
			t.Errorf("%s: blobValue(%q) = %q, want %q", c.name, c.stored, got, c.want)
		}
	}
}
