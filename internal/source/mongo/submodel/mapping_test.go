package submodel

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// makeInsertEvent builds a synthetic MongoDB "insert" change event BSON
// document suitable for bson.Unmarshal into a cdc.ChangeEvent.
func makeInsertEvent(smJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-insert"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(smJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeUpdateEvent(smJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-update"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(smJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeReplaceEvent(smJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-replace"}}},
		{Key: "operationType", Value: "replace"},
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(smJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeDeleteEvent(wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-delete"}}},
		{Key: "operationType", Value: "delete"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeIgnoredEvent(op string) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-" + op}}},
		{Key: "operationType", Value: op},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "aas-env"}, {Key: "coll", Value: "submodel-service"}}},
	}
}

// submodelJSONToBSONDoc marshals a JSON snippet into a BSON document as a raw
// []byte, so it can be assigned to a bson.Raw field in the test fixtures.
func submodelJSONToBSONDoc(jsonStr string) []byte {
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(jsonStr), true, &doc); err != nil {
		panic("submodelJSONToBSONDoc: " + err.Error())
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		panic("submodelJSONToBSONDoc: " + err.Error())
	}
	return raw
}

const sampleSubmodelJSON = `{
	"modelType": "Submodel",
	"id": "https://example.com/sm/submodel-1",
	"idShort": "TestSubmodel",
	"submodelElements": []
}`

// mustBSONMarshal marshals v to BSON or panics. Test-only.
func mustBSONMarshal(v any) bson.Raw {
	raw, err := bson.Marshal(v)
	if err != nil {
		panic("bson.Marshal: " + err.Error())
	}
	return raw
}

func TestMapChangeEvent_Insert(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 10, 30, 0, 0, time.UTC)
	raw := mustBSONMarshal(makeInsertEvent(sampleSubmodelJSON, wallTime))

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error: %v", err)
	}
	if ev == nil {
		t.Fatal("expected non-nil event for insert")
	}
	smEv, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("expected *event.SubmodelEvent, got %T", ev)
	}
	if smEv.Type != event.SmCreated {
		t.Errorf("Type = %v, want SmCreated", smEv.Type)
	}
	if smEv.Submodel == nil {
		t.Fatal("Submodel payload is nil")
	}
	if smEv.Submodel.ID() != "https://example.com/sm/submodel-1" {
		t.Errorf("Submodel.ID() = %q, want https://example.com/sm/submodel-1", smEv.Submodel.ID())
	}
	if got := smEv.Submodel.IDShort(); got == nil || *got != "TestSubmodel" {
		t.Errorf("Submodel.IDShort() = %v, want \"TestSubmodel\"", got)
	}
	if !smEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want %v (WallTime)", smEv.Timestamp, wallTime)
	}
}

func testUpdateOrReplace(t *testing.T, op string, fixture bson.D) {
	t.Helper()
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	raw := mustBSONMarshal(fixture)

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error for %s: %v", op, err)
	}
	if ev == nil {
		t.Fatalf("expected non-nil event for %s", op)
	}
	smEv, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("expected *event.SubmodelEvent for %s, got %T", op, ev)
	}
	if smEv.Type != event.SmUpdated {
		t.Errorf("%s: Type = %v, want SmUpdated", op, smEv.Type)
	}
	if smEv.Submodel == nil {
		t.Fatalf("%s: Submodel payload is nil", op)
	}
	if smEv.Submodel.ID() != "https://example.com/sm/submodel-1" {
		t.Errorf("%s: Submodel.ID() = %q, want https://example.com/sm/submodel-1", op, smEv.Submodel.ID())
	}
	if !smEv.Timestamp.Equal(wallTime) {
		t.Errorf("%s: Timestamp = %v, want %v", op, smEv.Timestamp, wallTime)
	}
}

func TestMapChangeEvent_Update(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	testUpdateOrReplace(t, "update", makeUpdateEvent(sampleSubmodelJSON, wallTime))
}

func TestMapChangeEvent_Replace(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	testUpdateOrReplace(t, "replace", makeReplaceEvent(sampleSubmodelJSON, wallTime))
}

func TestMapChangeEvent_Delete(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 12, 0, 0, 0, time.UTC)
	raw := mustBSONMarshal(makeDeleteEvent(wallTime))

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error: %v", err)
	}
	if ev == nil {
		t.Fatal("expected non-nil event for delete")
	}
	smEv, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("expected *event.SubmodelEvent, got %T", ev)
	}
	if smEv.Type != event.SmDeleted {
		t.Errorf("Type = %v, want SmDeleted", smEv.Type)
	}
	if smEv.Submodel == nil {
		t.Fatal("Submodel payload is nil")
	}
	if smEv.Submodel.ID() != "https://example.com/sm/submodel-1" {
		t.Errorf("Submodel.ID() = %q, want https://example.com/sm/submodel-1", smEv.Submodel.ID())
	}
	if !smEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want %v", smEv.Timestamp, wallTime)
	}
}

func TestMapChangeEvent_IgnoredOperations(t *testing.T) {
	for _, op := range []string{"drop", "dropDatabase", "invalidate", "rename"} {
		t.Run(op, func(t *testing.T) {
			raw := mustBSONMarshal(makeIgnoredEvent(op))
			ev, err := mapChangeEvent(raw)
			if err != nil {
				t.Errorf("%s: unexpected error: %v", op, err)
			}
			if ev != nil {
				t.Errorf("%s: expected nil event, got %T (%v)", op, ev, ev.ChangeType())
			}
		})
	}
}

func TestMapChangeEvent_InvalidBSON(t *testing.T) {
	_, err := mapChangeEvent(bson.Raw{0x00, 0x01, 0x02})
	if err == nil {
		t.Fatal("expected error for invalid BSON, got nil")
	}
}

func TestMapChangeEvent_InsertWithEmptyFullDocument(t *testing.T) {
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "wallTime", Value: time.Date(2026, 6, 22, 10, 0, 0, 0, time.UTC)},
	}
	raw := mustBSONMarshal(fix)

	_, err := mapChangeEvent(raw)
	if err == nil {
		t.Fatal("expected error for insert with empty fullDocument, got nil")
	}
}

// Compile-time assertion that NewSubmodel is available in the AAS Go SDK
// version pinned in go.mod (used in the delete branch).
var _ aastypes.ISubmodel = aastypes.NewSubmodel("id")
