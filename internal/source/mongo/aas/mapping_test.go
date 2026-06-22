package aas

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// makeInsertEvent builds a synthetic MongoDB "insert" change event BSON
// document suitable for bson.Unmarshal into mongoChangeEvent.
func makeInsertEvent(shellJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-insert"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.Raw(shellJSONToBSONDoc(shellJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeUpdateEvent(shellJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-update"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(shellJSONToBSONDoc(shellJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeReplaceEvent(shellJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-replace"}}},
		{Key: "operationType", Value: "replace"},
		{Key: "fullDocument", Value: bson.Raw(shellJSONToBSONDoc(shellJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeDeleteEvent(wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-delete"}}},
		{Key: "operationType", Value: "delete"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func makeIgnoredEvent(op string) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-" + op}}},
		{Key: "operationType", Value: op},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "aas-env"}, {Key: "coll", Value: "aas"}}},
	}
}

// shellJSONToBSONDoc marshals a JSON snippet into a BSON document as a raw
// []byte, so it can be assigned to a bson.Raw field in the test fixtures.
// We go via JSON because the AAS Go SDK and the test data are written in
// JSON shape; BSON re-encodes it losslessly for the bson.Raw field of
// mongoChangeEvent.
func shellJSONToBSONDoc(jsonStr string) []byte {
	var doc bson.D
	if err := bson.UnmarshalExtJSON([]byte(jsonStr), true, &doc); err != nil {
		panic("shellJSONToBSONDoc: " + err.Error())
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		panic("shellJSONToBSONDoc: " + err.Error())
	}
	return raw
}

const sampleShellJSON = `{
	"modelType": "AssetAdministrationShell",
	"id": "https://example.com/aas/shell-1",
	"idShort": "TestShell",
	"assetInformation": {
		"assetKind": "Instance",
		"globalAssetId": "https://example.com/asset/test-1"
	},
	"submodels": []
}`

func TestMapChangeEvent_Insert(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 10, 30, 0, 0, time.UTC)
	raw := mustBSONMarshal(makeInsertEvent(sampleShellJSON, wallTime))

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error: %v", err)
	}
	if ev == nil {
		t.Fatal("expected non-nil event for insert")
	}
	aasEv, ok := ev.(*event.AasEvent)
	if !ok {
		t.Fatalf("expected *event.AasEvent, got %T", ev)
	}
	if aasEv.Type != event.AasCreated {
		t.Errorf("Type = %v, want AasCreated", aasEv.Type)
	}
	if aasEv.AAS == nil {
		t.Fatal("AAS payload is nil")
	}
	if aasEv.AAS.ID() != "https://example.com/aas/shell-1" {
		t.Errorf("AAS.ID() = %q, want https://example.com/aas/shell-1", aasEv.AAS.ID())
	}
	if got := aasEv.AAS.IDShort(); got == nil || *got != "TestShell" {
		t.Errorf("AAS.IDShort() = %v, want \"TestShell\"", got)
	}
	if !aasEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want %v (WallTime)", aasEv.Timestamp, wallTime)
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
	aasEv, ok := ev.(*event.AasEvent)
	if !ok {
		t.Fatalf("expected *event.AasEvent for %s, got %T", op, ev)
	}
	if aasEv.Type != event.AasUpdated {
		t.Errorf("%s: Type = %v, want AasUpdated", op, aasEv.Type)
	}
	if aasEv.AAS == nil {
		t.Fatalf("%s: AAS payload is nil", op)
	}
	if aasEv.AAS.ID() != "https://example.com/aas/shell-1" {
		t.Errorf("%s: AAS.ID() = %q, want https://example.com/aas/shell-1", op, aasEv.AAS.ID())
	}
	if !aasEv.Timestamp.Equal(wallTime) {
		t.Errorf("%s: Timestamp = %v, want %v", op, aasEv.Timestamp, wallTime)
	}
}

func TestMapChangeEvent_Update(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	testUpdateOrReplace(t, "update", makeUpdateEvent(sampleShellJSON, wallTime))
}

func TestMapChangeEvent_Replace(t *testing.T) {
	wallTime := time.Date(2026, 6, 22, 11, 0, 0, 0, time.UTC)
	testUpdateOrReplace(t, "replace", makeReplaceEvent(sampleShellJSON, wallTime))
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
	aasEv, ok := ev.(*event.AasEvent)
	if !ok {
		t.Fatalf("expected *event.AasEvent, got %T", ev)
	}
	if aasEv.Type != event.AasDeleted {
		t.Errorf("Type = %v, want AasDeleted", aasEv.Type)
	}
	if aasEv.AAS == nil {
		t.Fatal("AAS payload is nil")
	}
	if aasEv.AAS.ID() != "https://example.com/aas/shell-1" {
		t.Errorf("AAS.ID() = %q, want https://example.com/aas/shell-1", aasEv.AAS.ID())
	}
	if !aasEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want %v", aasEv.Timestamp, wallTime)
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

func TestMapChangeEvent_WallTimePreferredOverClusterTime(t *testing.T) {
	// Build an event with WallTime set and a different ClusterTime; verify
	// the timestamp comes from WallTime, not ClusterTime.
	wallTime := time.Date(2026, 6, 22, 10, 30, 0, 0, time.UTC)
	raw := mustBSONMarshal(makeInsertEvent(sampleShellJSON, wallTime))

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error: %v", err)
	}
	aasEv := ev.(*event.AasEvent)
	if !aasEv.Timestamp.Equal(wallTime) {
		t.Errorf("Timestamp = %v, want WallTime %v", aasEv.Timestamp, wallTime)
	}
}

func TestMapChangeEvent_FallsBackToClusterTime(t *testing.T) {
	// Build an insert event without WallTime; the timestamp should come
	// from ClusterTime.T (Unix seconds).
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "fullDocument", Value: bson.Raw(shellJSONToBSONDoc(sampleShellJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
	}
	raw := mustBSONMarshal(fix)

	ev, err := mapChangeEvent(raw)
	if err != nil {
		t.Fatalf("mapChangeEvent returned error: %v", err)
	}
	aasEv := ev.(*event.AasEvent)
	want := time.Unix(1719000000, 0).UTC()
	if !aasEv.Timestamp.Equal(want) {
		t.Errorf("Timestamp = %v, want ClusterTime fallback %v", aasEv.Timestamp, want)
	}
}

func TestMapChangeEvent_InvalidBSON(t *testing.T) {
	// Truncated bytes are not a valid BSON document.
	_, err := mapChangeEvent(bson.Raw{0x00, 0x01, 0x02})
	if err == nil {
		t.Fatal("expected error for invalid BSON, got nil")
	}
}

func TestMapChangeEvent_InsertWithEmptyFullDocument(t *testing.T) {
	// An insert with no fullDocument should produce a decoding error
	// (rather than silently emitting an empty event).
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "insert"},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "wallTime", Value: time.Date(2026, 6, 22, 10, 0, 0, 0, time.UTC)},
	}
	raw := mustBSONMarshal(fix)

	_, err := mapChangeEvent(raw)
	if err == nil {
		t.Fatal("expected error for insert with empty fullDocument, got nil")
	}
}

// Compile-time assertion that NewAssetAdministrationShell is available in
// the AAS Go SDK version pinned in go.mod (used in the delete branch).
var _ aastypes.IAssetAdministrationShell = aastypes.NewAssetAdministrationShell("id", nil)

// mustBSONMarshal marshals v to BSON or panics. Test-only.
func mustBSONMarshal(v any) bson.Raw {
	raw, err := bson.Marshal(v)
	if err != nil {
		panic("bson.Marshal: " + err.Error())
	}
	return raw
}
