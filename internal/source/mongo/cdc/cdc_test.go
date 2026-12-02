package cdc

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// mustBSONMarshal marshals v to BSON or panics. Test-only.
func mustBSONMarshal(v any) bson.Raw {
	raw, err := bson.Marshal(v)
	if err != nil {
		panic("bson.Marshal: " + err.Error())
	}
	return raw
}

// jsonToBSONDoc marshals a JSON snippet into a BSON document as raw []byte so
// it can be assigned to a bson.Raw field in test fixtures.
func jsonToBSONDoc(jsonStr string) []byte {
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(jsonStr), true, &doc); err != nil {
		panic("jsonToBSONDoc: " + err.Error())
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		panic("jsonToBSONDoc: " + err.Error())
	}
	return raw
}

func TestDecodeChangeEvent_Fields(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 10, 30, 0, 0, time.UTC)
	fix := bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.Raw(jsonToBSONDoc(`{"id":"sm-1"}`))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "sm-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}

	ce, err := DecodeChangeEvent(mustBSONMarshal(fix))
	if err != nil {
		t.Fatalf("DecodeChangeEvent returned error: %v", err)
	}
	if ce.OperationType != "insert" {
		t.Errorf("OperationType = %q, want insert", ce.OperationType)
	}
	if ce.DocumentKey.ID != "sm-1" {
		t.Errorf("DocumentKey.ID = %q, want sm-1", ce.DocumentKey.ID)
	}
	if len(ce.FullDocument) == 0 {
		t.Error("FullDocument is empty, want populated")
	}
}

func TestDecodeChangeEvent_InvalidBSON(t *testing.T) {
	_, err := DecodeChangeEvent(bson.Raw{0x00, 0x01, 0x02})
	if err == nil {
		t.Fatal("expected error for invalid BSON, got nil")
	}
}

func TestChangeEvent_Timestamp_WallTimePreferred(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 10, 30, 0, 0, time.UTC)
	ce := ChangeEvent{
		WallTime:    wallTime,
		ClusterTime: bson.Timestamp{T: 1719000000, I: 1},
	}
	if got := ce.Timestamp(); !got.Equal(wallTime) {
		t.Errorf("Timestamp() = %v, want WallTime %v", got, wallTime)
	}
}

func TestChangeEvent_Timestamp_FallsBackToClusterTime(t *testing.T) {
	ce := ChangeEvent{
		ClusterTime: bson.Timestamp{T: 1719000000, I: 1},
	}
	want := time.Unix(1719000000, 0).UTC()
	if got := ce.Timestamp(); !got.Equal(want) {
		t.Errorf("Timestamp() = %v, want ClusterTime fallback %v", got, want)
	}
}

func TestDecodeDocument_NormalizesNestedBSON(t *testing.T) {
	doc := jsonToBSONDoc(`{
		"id": "sm-1",
		"nested": {"a": 1, "b": [1, 2, 3]},
		"list": [{"x": "y"}]
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["id"] != "sm-1" {
		t.Errorf("m[id] = %v, want sm-1", m["id"])
	}
	// Nested document must be a plain Go map, not a bson.D.
	nested, ok := m["nested"].(map[string]any)
	if !ok {
		t.Fatalf("m[nested] is %T, want map[string]any", m["nested"])
	}
	if _, ok := nested["b"].([]any); !ok {
		t.Errorf("nested[b] is %T, want []any", nested["b"])
	}
	list, ok := m["list"].([]any)
	if !ok {
		t.Fatalf("m[list] is %T, want []any", m["list"])
	}
	if _, ok := list[0].(map[string]any); !ok {
		t.Errorf("list[0] is %T, want map[string]any", list[0])
	}
}

func TestDecodeDocument_StripsReservedKeys(t *testing.T) {
	// A realistic BaSyx-Java / Spring Data MongoDB document: the AAS payload at
	// the document root alongside MongoDB's mandatory "_id" and Spring's
	// "_class" type hints, both at the top level and nested. The SDK rejects
	// unexpected properties, so all of them must be stripped before jsonization.
	doc := jsonToBSONDoc(`{
		"_id": "https://example.com/aas/shell-1",
		"_class": "org.eclipse.digitaltwin.basyx.aasrepository.AAS",
		"id": "https://example.com/aas/shell-1",
		"idShort": "TestShell",
		"assetInformation": {
			"_class": "org.eclipse.digitaltwin.basyx.AssetInformation",
			"assetKind": "Instance"
		},
		"submodels": [
			{"_class": "x", "type": "ModelReference"}
		]
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if _, ok := m["_id"]; ok {
		t.Error("top-level _id was not stripped")
	}
	if _, ok := m["_class"]; ok {
		t.Error("top-level _class was not stripped")
	}
	// AAS's own "id" must survive.
	if m["id"] != "https://example.com/aas/shell-1" {
		t.Errorf("m[id] = %v, want the shell id", m["id"])
	}
	// Nested _class must be stripped too.
	ai, ok := m["assetInformation"].(map[string]any)
	if !ok {
		t.Fatalf("m[assetInformation] is %T, want map[string]any", m["assetInformation"])
	}
	if _, ok := ai["_class"]; ok {
		t.Error("nested _class was not stripped")
	}
	if ai["assetKind"] != "Instance" {
		t.Errorf("assetInformation[assetKind] = %v, want Instance", ai["assetKind"])
	}
	// _class inside an array element must be stripped.
	sms, ok := m["submodels"].([]any)
	if !ok {
		t.Fatalf("m[submodels] is %T, want []any", m["submodels"])
	}
	sm0, ok := sms[0].(map[string]any)
	if !ok {
		t.Fatalf("submodels[0] is %T, want map[string]any", sms[0])
	}
	if _, ok := sm0["_class"]; ok {
		t.Error("_class inside array element was not stripped")
	}
}

func TestDecodeDocument_EmptyDocument(t *testing.T) {
	_, err := DecodeDocument(bson.Raw{})
	if err == nil {
		t.Fatal("expected error for empty document, got nil")
	}
}

func TestDecodeDocument_SynthesizesIDFromMongoID(t *testing.T) {
	// BaSyx-Java uses the AAS id as the Mongo _id and does not persist a
	// separate "id" field. DecodeDocument must restore "id" from _id before
	// stripping _id, or the SDK rejects the document (Identifiable.id required).
	doc := jsonToBSONDoc(`{
		"_id": "https://example.com/aas/dump",
		"_class": "c",
		"idShort": "Dump"
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["id"] != "https://example.com/aas/dump" {
		t.Errorf("m[id] = %v, want synthesized from _id", m["id"])
	}
	if _, ok := m["_id"]; ok {
		t.Error("_id was not stripped after synthesis")
	}
}

func TestDecodeDocument_PreservesExistingID(t *testing.T) {
	// When both _id and id are present (e.g. the controlled-insert
	// fixtures), the real "id" wins and is not overwritten.
	doc := jsonToBSONDoc(`{
		"_id": "mongo-key",
		"id": "https://example.com/aas/real"
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["id"] != "https://example.com/aas/real" {
		t.Errorf("m[id] = %v, want the existing id (not overwritten from _id)", m["id"])
	}
}

func TestDecodeDocument_DoesNotSynthesizeFromNonStringID(t *testing.T) {
	// A non-string _id (e.g. ObjectID from a non-BaSyx writer) must not be
	// promoted to the AAS id.
	doc := jsonToBSONDoc(`{"_id": {"$oid": "64abcdef1123456789012345"}, "idShort": "x"}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if _, ok := m["id"]; ok {
		t.Errorf("m[id] = %v, want absent (non-string _id must not be promoted)", m["id"])
	}
}

func TestDecodeDocument_NormalizesBaSyxEnumNames(t *testing.T) {
	// BaSyx-Java persists the SCREAMING_SNAKE_CASE Java enum name for the
	// PascalCase spec enums (AssetKind, ModellingKind/QualifierKind, EntityType).
	// DecodeDocument must translate them back to the spec form the SDK requires.
	doc := jsonToBSONDoc(`{
		"_id": "x",
		"_class": "c",
		"assetInformation": {"assetKind": "INSTANCE"},
		"kind": "TEMPLATE",
		"entityType": "SELF_MANAGED_ENTITY"
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	ai, ok := m["assetInformation"].(map[string]any)
	if !ok {
		t.Fatalf("m[assetInformation] is %T, want map[string]any", m["assetInformation"])
	}
	if ai["assetKind"] != "Instance" {
		t.Errorf("assetInformation[assetKind] = %v, want Instance", ai["assetKind"])
	}
	if m["kind"] != "Template" {
		t.Errorf("m[kind] = %v, want Template", m["kind"])
	}
	if m["entityType"] != "SelfManagedEntity" {
		t.Errorf("m[entityType] = %v, want SelfManagedEntity", m["entityType"])
	}
}

func TestDecodeDocument_LeavesCanonicalEnumValues(t *testing.T) {
	// Spec-canonical (mixed-case) values must be left untouched so documents
	// from other writers are unaffected.
	doc := jsonToBSONDoc(`{
		"assetInformation": {"assetKind": "Instance"},
		"kind": "Instance"
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	ai := m["assetInformation"].(map[string]any)
	if ai["assetKind"] != "Instance" {
		t.Errorf("assetInformation[assetKind] = %v, want Instance (untouched)", ai["assetKind"])
	}
	if m["kind"] != "Instance" {
		t.Errorf("m[kind] = %v, want Instance (untouched)", m["kind"])
	}
}

func TestDecodeDocument_DoesNotCorruptNonPascalEnums(t *testing.T) {
	// Enums whose spec values are legitimately non-PascalCase must NOT be
	// transformed: DataTypeIec61360 (UPPER_SNAKE), DataTypeDefXsd (xs:…),
	// Direction (lowercase). See specEnumFields in cdc.go.
	doc := jsonToBSONDoc(`{
		"dataType": "INTEGER_COUNT",
		"valueType": "xs:string",
		"direction": "input",
		"state": "off"
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["dataType"] != "INTEGER_COUNT" {
		t.Errorf("m[dataType] = %v, want INTEGER_COUNT (spec is UPPER_SNAKE)", m["dataType"])
	}
	if m["valueType"] != "xs:string" {
		t.Errorf("m[valueType] = %v, want xs:string", m["valueType"])
	}
	if m["direction"] != "input" {
		t.Errorf("m[direction] = %v, want input", m["direction"])
	}
	if m["state"] != "off" {
		t.Errorf("m[state] = %v, want off", m["state"])
	}
}

func TestDecodeDocument_SynthesizesModelTypeFromClassNested(t *testing.T) {
	// BaSyx persists a 1:1 mirror of the aas4j Java classes: nested submodel
	// elements carry the Spring _class type hint but NO modelType discriminator.
	// DecodeDocument must synthesize modelType (Default<X> -> X) before _class is
	// stripped, or the SDK rejects the element (modelType required).
	doc := jsonToBSONDoc(`{
		"_id": "sm-1",
		"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultSubmodel",
		"idShort": "S",
		"submodelElements": [
			{"_class":"org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultProperty","idShort":"P","value":"42"}
		]
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["modelType"] != "Submodel" {
		t.Errorf("root modelType = %v, want Submodel (synthesized from _class)", m["modelType"])
	}
	elems, ok := m["submodelElements"].([]any)
	if !ok {
		t.Fatalf("submodelElements is %T, want []any", m["submodelElements"])
	}
	p, ok := elems[0].(map[string]any)
	if !ok {
		t.Fatalf("submodelElements[0] is %T, want map[string]any", elems[0])
	}
	if p["modelType"] != "Property" {
		t.Errorf("nested modelType = %v, want Property (synthesized from _class)", p["modelType"])
	}
	if _, ok := p["_class"]; ok {
		t.Error("nested _class was not stripped after modelType synthesis")
	}
}

func TestDecodeDocument_DoesNotSynthesizeModelTypeForNonModelTypeClass(t *testing.T) {
	// Types without a modelType in the AAS JSON model (Reference, LangStringTextType,
	// ...) must NOT get one — the SDK rejects unexpected properties, so a wrongly
	// added modelType would discard the whole document.
	doc := jsonToBSONDoc(`{
		"_id": "sm-1",
		"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultSubmodel",
		"idShort": "S",
		"semanticId": {
			"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultReference",
			"type": "ExternalReference"
		},
		"displayName": [
			{"_class":"org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultLangStringNameType","language":"en","text":"S"}
		]
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	ref, ok := m["semanticId"].(map[string]any)
	if !ok {
		t.Fatalf("semanticId is %T, want map[string]any", m["semanticId"])
	}
	if _, ok := ref["modelType"]; ok {
		t.Errorf("Reference wrongly got a modelType: %v", ref["modelType"])
	}
	names, ok := m["displayName"].([]any)
	if !ok {
		t.Fatalf("displayName is %T, want []any", m["displayName"])
	}
	name0, ok := names[0].(map[string]any)
	if !ok {
		t.Fatalf("displayName[0] is %T, want map[string]any", names[0])
	}
	if _, ok := name0["modelType"]; ok {
		t.Errorf("LangStringNameType wrongly got a modelType: %v", name0["modelType"])
	}
}

func TestDecodeDocument_PreservesExistingModelType(t *testing.T) {
	// An already-present modelType (e.g. controlled-insert fixtures, or a
	// document where both _class and modelType exist) must not be overwritten.
	doc := jsonToBSONDoc(`{
		"_id": "sm-1",
		"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultSubmodel",
		"modelType": "Submodel",
		"idShort": "S"
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["modelType"] != "Submodel" {
		t.Errorf("modelType = %v, want Submodel (untouched)", m["modelType"])
	}
}

func TestDecodeDocument_NormalizesLowercaseAndXsdEnums(t *testing.T) {
	// BaSyx persists Java enum constant names for ALL enums, including the ones
	// whose spec form is lowercase (Direction, StateOfEvent) or xs:-prefixed
	// (DataTypeDefXsd). The earlier assumption that those were already spec-form
	// was wrong.
	doc := jsonToBSONDoc(`{
		"_id": "x",
		"submodelElements": [
			{"_class":"org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultProperty","idShort":"P","valueType":"INT","value":"1"},
			{"_class":"org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultBasicEventElement","idShort":"E","direction":"INPUT","state":"OFF"}
		]
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	elems := m["submodelElements"].([]any)
	prop := elems[0].(map[string]any)
	if prop["valueType"] != "xs:int" {
		t.Errorf("valueType = %v, want xs:int", prop["valueType"])
	}
	ev := elems[1].(map[string]any)
	if ev["direction"] != "input" {
		t.Errorf("direction = %v, want input", ev["direction"])
	}
	if ev["state"] != "off" {
		t.Errorf("state = %v, want off", ev["state"])
	}
}

func TestDecodeDocument_NormalizesUnderscoredXsdEnum(t *testing.T) {
	// A multi-word DataTypeDefXsd value: the Java name DATE_TIME must map to the
	// spec form xs:dateTime regardless of the underscore placement.
	doc := jsonToBSONDoc(`{"_id":"x","valueType":"DATE_TIME"}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["valueType"] != "xs:dateTime" {
		t.Errorf("valueType = %v, want xs:dateTime", m["valueType"])
	}
}

func TestDecodeDocument_LeavesUnknownEnumValueUntouched(t *testing.T) {
	// A value that matches no spec enum must be left as-is (no silent data loss;
	// the SDK surfaces the real error downstream).
	doc := jsonToBSONDoc(`{"_id":"x","assetKind":"SOMETHING_ELSE"}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	if m["assetKind"] != "SOMETHING_ELSE" {
		t.Errorf("assetKind = %v, want SOMETHING_ELSE (untouched)", m["assetKind"])
	}
}

func TestDecodeDocument_NormalizesReferenceAndKeyTypeEnums(t *testing.T) {
	// A Reference mirrors two more enums BaSyx persists as Java names under the
	// shared "type" key: ReferenceTypes (Reference.type) and KeyTypes (Key.type).
	doc := jsonToBSONDoc(`{
		"_id": "x",
		"semanticId": {
			"_class": "org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultReference",
			"type": "MODEL_REFERENCE",
			"keys": [{"type": "SUBMODEL", "value": "sm-1"}]
		}
	}`)

	m, err := DecodeDocument(bson.Raw(doc))
	if err != nil {
		t.Fatalf("DecodeDocument returned error: %v", err)
	}
	ref := m["semanticId"].(map[string]any)
	if ref["type"] != "ModelReference" {
		t.Errorf("Reference type = %v, want ModelReference", ref["type"])
	}
	key := ref["keys"].([]any)[0].(map[string]any)
	if key["type"] != "Submodel" {
		t.Errorf("Key type = %v, want Submodel", key["type"])
	}
}

func TestEnumLookup_NoCanonicalCollisions(t *testing.T) {
	// normalizeEnums matches by canonical form; if two distinct spec values in a
	// field shared a canonical key, buildEnumLookup would silently drop one and a
	// real value could be mis-mapped. Guard against that for every field.
	fields := map[string][]string{"Reference.type": referenceTypes, "Key.type": keyTypes}
	for field, values := range specEnumValues {
		fields[field] = values
	}
	for field, values := range fields {
		seen := make(map[string]string, len(values))
		for _, v := range values {
			c := canonicalizeEnum(v)
			if prev, ok := seen[c]; ok {
				t.Errorf("field %q: %q and %q share canonical form %q", field, prev, v, c)
			}
			seen[c] = v
		}
	}
}

func TestNormalizeBSONValue_ConvertsContainers(t *testing.T) {
	in := bson.D{
		{Key: "a", Value: bson.A{int32(1), "two", bson.D{{Key: "nested", Value: true}}}},
	}
	out, ok := NormalizeBSONValue(in).(map[string]any)
	if !ok {
		t.Fatalf("NormalizeBSONValue returned %T, want map[string]any", NormalizeBSONValue(in))
	}
	arr, ok := out["a"].([]any)
	if !ok {
		t.Fatalf("out[a] is %T, want []any", out["a"])
	}
	if len(arr) != 3 {
		t.Fatalf("len(arr) = %d, want 3", len(arr))
	}
	nested, ok := arr[2].(map[string]any)
	if !ok {
		t.Fatalf("arr[2] is %T, want map[string]any", arr[2])
	}
	if nested["nested"] != true {
		t.Errorf("nested[nested] = %v, want true", nested["nested"])
	}
}
