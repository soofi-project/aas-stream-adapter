package conceptdescription

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// makeInsertEvent builds a synthetic MongoDB "insert" change event BSON
// document suitable for bson.Unmarshal into a cdc.ChangeEvent.
func makeInsertEvent(cdJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-insert"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.Raw(conceptDescriptionJSONToBSONDoc(cdJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/cd/cd-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeUpdateEvent(cdJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-update"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(conceptDescriptionJSONToBSONDoc(cdJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/cd/cd-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeReplaceEvent(cdJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-replace"}}},
		{Key: "operationType", Value: "replace"},
		{Key: "fullDocument", Value: bson.Raw(conceptDescriptionJSONToBSONDoc(cdJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/cd/cd-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeDeleteEvent(wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-delete"}}},
		{Key: "operationType", Value: "delete"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/cd/cd-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeIgnoredEvent(op string) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-" + op}}},
		{Key: "operationType", Value: op},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "aas-env"}, {Key: "coll", Value: "cd-repo"}}},
	}
}

// conceptDescriptionJSONToBSONDoc marshals a JSON snippet into a BSON document
// as a raw []byte, so it can be assigned to a bson.Raw field in the test
// fixtures.
func conceptDescriptionJSONToBSONDoc(jsonStr string) []byte {
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(jsonStr), true, &doc); err != nil {
		panic("conceptDescriptionJSONToBSONDoc: " + err.Error())
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		panic("conceptDescriptionJSONToBSONDoc: " + err.Error())
	}
	return raw
}

const sampleConceptDescriptionJSON = `{
	"modelType": "ConceptDescription",
	"id": "https://example.com/cd/cd-1",
	"idShort": "TestConceptDescription"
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
	raw := mustBSONMarshal(makeInsertEvent(sampleConceptDescriptionJSON, wallTime))

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error: %v", err)
	}
	if ev == nil {
		t.Fatal("expected non-nil event for insert")
	}
	cdEv, ok := ev.(*event.ConceptDescriptionEvent)
	if !ok {
		t.Fatalf("expected *event.ConceptDescriptionEvent, got %T", ev)
	}
	if cdEv.Type != event.CdCreated {
		t.Errorf("Type = %v, want CdCreated", cdEv.Type)
	}
	if cdEv.ConceptDescription == nil {
		t.Fatal("ConceptDescription payload is nil")
	}
	if cdEv.ConceptDescription.ID() != "https://example.com/cd/cd-1" {
		t.Errorf("ConceptDescription.ID() = %q, want https://example.com/cd/cd-1", cdEv.ConceptDescription.ID())
	}
	if got := cdEv.ConceptDescription.IDShort(); got == nil || *got != "TestConceptDescription" {
		t.Errorf("ConceptDescription.IDShort() = %v, want \"TestConceptDescription\"", got)
	}
	if !cdEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want %v (WallTime)", cdEv.Timestamp, wallTime)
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
	cdEv, ok := ev.(*event.ConceptDescriptionEvent)
	if !ok {
		t.Fatalf("expected *event.ConceptDescriptionEvent for %s, got %T", op, ev)
	}
	if cdEv.Type != event.CdUpdated {
		t.Errorf("%s: Type = %v, want CdUpdated", op, cdEv.Type)
	}
	if cdEv.ConceptDescription == nil {
		t.Fatalf("%s: ConceptDescription payload is nil", op)
	}
	if cdEv.ConceptDescription.ID() != "https://example.com/cd/cd-1" {
		t.Errorf("%s: ConceptDescription.ID() = %q, want https://example.com/cd/cd-1", op, cdEv.ConceptDescription.ID())
	}
	if !cdEv.Timestamp.Equal(wallTime) {
		t.Errorf("%s: Timestamp = %v, want %v", op, cdEv.Timestamp, wallTime)
	}
}

func TestMapChangeEvent_Update(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	testUpdateOrReplace(t, "update", makeUpdateEvent(sampleConceptDescriptionJSON, wallTime))
}

func TestMapChangeEvent_Replace(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	testUpdateOrReplace(t, "replace", makeReplaceEvent(sampleConceptDescriptionJSON, wallTime))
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
	cdEv, ok := ev.(*event.ConceptDescriptionEvent)
	if !ok {
		t.Fatalf("expected *event.ConceptDescriptionEvent, got %T", ev)
	}
	if cdEv.Type != event.CdDeleted {
		t.Errorf("Type = %v, want CdDeleted", cdEv.Type)
	}
	if cdEv.ConceptDescription == nil {
		t.Fatal("ConceptDescription payload is nil")
	}
	if cdEv.ConceptDescription.ID() != "https://example.com/cd/cd-1" {
		t.Errorf("ConceptDescription.ID() = %q, want https://example.com/cd/cd-1", cdEv.ConceptDescription.ID())
	}
	if !cdEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want %v", cdEv.Timestamp, wallTime)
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
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/cd/cd-1"}}},
		{Key: "wallTime", Value: time.Date(2026, 6, 22, 10, 0, 0, 0, time.UTC)},
	}
	raw := mustBSONMarshal(fix)

	_, err := mapChangeEvent(raw)
	if err == nil {
		t.Fatal("expected error for insert with empty fullDocument, got nil")
	}
}

// Compile-time assertion that NewConceptDescription is available in the AAS Go
// SDK version pinned in go.mod (used in the delete branch).
var _ aastypes.IConceptDescription = aastypes.NewConceptDescription("id")
