package cdc

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// BaSyx Java stores Blob.value (Java byte[]) as BSON Binary. The SDK expects
// a base64 string, so the decoder must convert it, or every document holding
// a Blob fails the SDK (#280, walkthrough B5-F1).
func TestNormalizeBSONValue_ConvertsBinaryToBase64(t *testing.T) {
	for _, c := range []struct {
		subtype byte
		data    string
		want    string
	}{
		{bson.TypeBinaryGeneric, "hello", "aGVsbG8="},
		{bson.TypeBinaryBinaryOld, "hi", "aGk="},
	} {
		in := bson.D{{Key: "value", Value: bson.Binary{Subtype: c.subtype, Data: []byte(c.data)}}}
		if got := NormalizeBSONValue(in).(map[string]any)["value"]; got != c.want {
			t.Errorf("subtype %#x: value = %#v, want %q", c.subtype, got, c.want)
		}
	}
}

// Other subtypes (UUID, MD5, user-defined, ...) carry no AAS byte array; they
// stay as they are, so the SDK reports them instead of a silent reinterpretation.
func TestNormalizeBSONValue_LeavesOtherBinarySubtypes(t *testing.T) {
	in := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 16)}
	got := NormalizeBSONValue(bson.D{{Key: "value", Value: in}}).(map[string]any)["value"]
	if _, ok := got.(bson.Binary); !ok {
		t.Errorf("UUID binary became %T (%v), want it left as bson.Binary", got, got)
	}
}

// A Blob decoded from a stored document, inside an element list and as an
// annotation, ends up as base64 text.
func TestDecodeDocument_BlobValueBecomesBase64(t *testing.T) {
	doc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "sm"},
		{Key: "submodelElements", Value: bson.A{
			bson.D{{Key: "_class", Value: "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultBlob"}, {Key: "idShort", Value: "B"},
				{Key: "value", Value: bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: []byte("hello")}}},
			bson.D{{Key: "_class", Value: "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultAnnotatedRelationshipElement"}, {Key: "idShort", Value: "A"},
				{Key: "annotations", Value: bson.A{
					bson.D{{Key: "_class", Value: "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultBlob"}, {Key: "idShort", Value: "AB"},
						{Key: "value", Value: bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: []byte("hi")}}},
				}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := DecodeDocument(doc)
	if err != nil {
		t.Fatalf("DecodeDocument: %v", err)
	}
	els := m["submodelElements"].([]any)
	if got := els[0].(map[string]any)["value"]; got != "aGVsbG8=" {
		t.Errorf("Blob value = %#v, want aGVsbG8=", got)
	}
	ann := els[1].(map[string]any)["annotations"].([]any)[0].(map[string]any)
	if got := ann["value"]; got != "aGk=" {
		t.Errorf("annotation Blob value = %#v, want aGk=", got)
	}
}

// Qualifier.type is free text (QualifierType is a NameType). Only a
// Reference's type and its keys' types are enums, so a qualifier type that
// happens to spell an enum value must stay as written (#280, B5-F2).
func TestDecodeDocument_LeavesQualifierTypeAsWritten(t *testing.T) {
	doc := jsonToBSONDoc(`{
		"_id": "x",
		"qualifiers": [
			{"type": "property", "valueType": "STRING", "kind": "CONCEPT_QUALIFIER", "value": "a"},
			{"type": "MODEL_REFERENCE", "valueType": "INT", "value": "1"},
			{"type": "submodel", "valueType": "STRING", "value": "b",
			 "valueId": {"type": "EXTERNAL_REFERENCE", "keys": [{"type": "GLOBAL_REFERENCE", "value": "urn:v"}]}}
		]
	}`)
	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument: %v", err)
	}
	qs := m["qualifiers"].([]any)
	for i, want := range []string{"property", "MODEL_REFERENCE", "submodel"} {
		if got := qs[i].(map[string]any)["type"]; got != want {
			t.Errorf("qualifier %d type = %v, want %q as written", i, got, want)
		}
	}
	// The qualifier's real enums are still normalised.
	q0 := qs[0].(map[string]any)
	if q0["valueType"] != "xs:string" || q0["kind"] != "ConceptQualifier" {
		t.Errorf("qualifier 0 valueType/kind = %v/%v, want xs:string/ConceptQualifier", q0["valueType"], q0["kind"])
	}
	// A Reference nested in the qualifier (valueId) is still normalised.
	ref := qs[2].(map[string]any)["valueId"].(map[string]any)
	if ref["type"] != "ExternalReference" {
		t.Errorf("valueId type = %v, want ExternalReference", ref["type"])
	}
	if key := ref["keys"].([]any)[0].(map[string]any); key["type"] != "GlobalReference" {
		t.Errorf("valueId key type = %v, want GlobalReference", key["type"])
	}
}

// References keep being normalised wherever they sit: semanticId,
// semanticIdListElement, a ReferenceElement's value, a referredSemanticId
// inside a Reference.
func TestDecodeDocument_NormalizesNestedReferences(t *testing.T) {
	doc := jsonToBSONDoc(`{
		"_id": "x",
		"submodelElements": [
			{"idShort": "L", "semanticIdListElement": {"type": "EXTERNAL_REFERENCE", "keys": [{"type": "GLOBAL_REFERENCE", "value": "urn:l"}]}},
			{"idShort": "R", "value": {"type": "MODEL_REFERENCE",
				"keys": [{"type": "SUBMODEL", "value": "sm"}, {"type": "SUBMODEL_ELEMENT_COLLECTION", "value": "C"}],
				"referredSemanticId": {"type": "EXTERNAL_REFERENCE", "keys": [{"type": "GLOBAL_REFERENCE", "value": "urn:r"}]}}}
		]
	}`)
	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument: %v", err)
	}
	els := m["submodelElements"].([]any)
	l := els[0].(map[string]any)["semanticIdListElement"].(map[string]any)
	if l["type"] != "ExternalReference" || l["keys"].([]any)[0].(map[string]any)["type"] != "GlobalReference" {
		t.Errorf("semanticIdListElement = %v, want normalised types", l)
	}
	r := els[1].(map[string]any)["value"].(map[string]any)
	keys := r["keys"].([]any)
	if r["type"] != "ModelReference" || keys[0].(map[string]any)["type"] != "Submodel" || keys[1].(map[string]any)["type"] != "SubmodelElementCollection" {
		t.Errorf("ReferenceElement value = %v, want normalised types", r)
	}
	rs := r["referredSemanticId"].(map[string]any)
	if rs["type"] != "ExternalReference" || rs["keys"].([]any)[0].(map[string]any)["type"] != "GlobalReference" {
		t.Errorf("referredSemanticId = %v, want normalised types", rs)
	}
}

// Through the driver, the old binary subtype 0x02 arrives without its inner
// length prefix, so only the payload is encoded.
func TestDecodeDocument_OldBinarySubtypeRoundTrip(t *testing.T) {
	doc, err := bson.Marshal(bson.D{{Key: "_id", Value: "sm"},
		{Key: "value", Value: bson.Binary{Subtype: bson.TypeBinaryBinaryOld, Data: []byte("hi")}}})
	if err != nil {
		t.Fatal(err)
	}
	m, err := DecodeDocument(doc)
	if err != nil {
		t.Fatalf("DecodeDocument: %v", err)
	}
	if m["value"] != "aGk=" {
		t.Errorf("value = %#v, want aGk=", m["value"])
	}
}
