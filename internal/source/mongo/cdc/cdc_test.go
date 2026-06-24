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
