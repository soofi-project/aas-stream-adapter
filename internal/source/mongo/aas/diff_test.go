package aas

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// makeUpdateEventWithPreImage builds a synthetic "update" change event that
// carries both fullDocument (post) and fullDocumentBeforeChange (pre), as a
// change stream opened with fullDocumentBeforeChange delivers when
// changeStreamPreAndPostImages is enabled on the collection (#86).
func makeUpdateEventWithPreImage(preJSON, postJSON string, wallTime time.Time) bson.D {
	return bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "resume-token-update-preimage"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(shellJSONToBSONDoc(postJSON))},
		{Key: "fullDocumentBeforeChange", Value: bson.Raw(shellJSONToBSONDoc(preJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func smRefJSON(submodelID string) string {
	return `{"type": "ModelReference", "keys": [{"type": "Submodel", "value": "` + submodelID + `"}]}`
}

func shellWith(assetKind, globalAssetID, submodelRefs string) string {
	return `{
		"modelType": "AssetAdministrationShell",
		"id": "https://example.com/aas/shell-1",
		"idShort": "TestShell",
		"assetInformation": {
			"assetKind": "` + assetKind + `",
			"globalAssetId": "` + globalAssetID + `"
		},
		"submodels": [` + submodelRefs + `]
	}`
}

func mapEvents(t *testing.T, fixture bson.D) []*event.AasEvent {
	t.Helper()
	evs, err := mapChangeEvents(mustBSONMarshal(fixture), nil)
	if err != nil {
		t.Fatalf("mapChangeEvents returned error: %v", err)
	}
	out := make([]*event.AasEvent, len(evs))
	for i, ev := range evs {
		aasEv, ok := ev.(*event.AasEvent)
		if !ok {
			t.Fatalf("event %d: expected *event.AasEvent, got %T", i, ev)
		}
		out[i] = aasEv
	}
	return out
}

func TestDiff_SubmodelRefAddedAndDeleted(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := shellWith("Instance", "https://example.com/asset/test-1",
		smRefJSON("https://example.com/sm/old"))
	post := shellWith("Instance", "https://example.com/asset/test-1",
		smRefJSON("https://example.com/sm/new"))

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 2 {
		t.Fatalf("expected 2 events (deleted, added), got %d", len(events))
	}
	if events[0].Type != event.SmRefDeleted {
		t.Errorf("event 0 = %v, want SmRefDeleted", events[0].Type)
	}
	if events[0].SubmodelRef == nil || len(events[0].SubmodelRef.Keys()) == 0 ||
		events[0].SubmodelRef.Keys()[0].Value() != "https://example.com/sm/old" {
		t.Errorf("SmRefDeleted payload = %v, want reference to sm/old", events[0].SubmodelRef)
	}
	if events[1].Type != event.SmRefAdded {
		t.Errorf("event 1 = %v, want SmRefAdded", events[1].Type)
	}
	if events[1].SubmodelRef == nil || len(events[1].SubmodelRef.Keys()) == 0 ||
		events[1].SubmodelRef.Keys()[0].Value() != "https://example.com/sm/new" {
		t.Errorf("SmRefAdded payload = %v, want reference to sm/new", events[1].SubmodelRef)
	}
	for i, ev := range events {
		if ev.AAS == nil || ev.AAS.ID() != "https://example.com/aas/shell-1" {
			t.Errorf("event %d: AAS payload missing or wrong id", i)
		}
		if !ev.Timestamp.Equal(wallTime) {
			t.Errorf("event %d: Timestamp = %v, want %v", i, ev.Timestamp, wallTime)
		}
	}
}

func TestDiff_AssetInformationSet(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := shellWith("Instance", "https://example.com/asset/test-1", "")
	post := shellWith("Instance", "https://example.com/asset/test-2", "")

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Type != event.AssetInformationSet {
		t.Errorf("Type = %v, want AssetInformationSet", events[0].Type)
	}
	if events[0].AssetInformation == nil {
		t.Fatal("AssetInformation payload is nil")
	}
	if got := events[0].AssetInformation.GlobalAssetID(); got == nil || *got != "https://example.com/asset/test-2" {
		t.Errorf("AssetInformation.GlobalAssetID() = %v, want the new value", got)
	}
}

func TestDiff_OtherChangeEmitsAasUpdated(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := shellWith("Instance", "https://example.com/asset/test-1", "")
	post := `{
		"modelType": "AssetAdministrationShell",
		"id": "https://example.com/aas/shell-1",
		"idShort": "RenamedShell",
		"assetInformation": {
			"assetKind": "Instance",
			"globalAssetId": "https://example.com/asset/test-1"
		},
		"submodels": []
	}`

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Type != event.AasUpdated {
		t.Errorf("Type = %v, want AasUpdated", events[0].Type)
	}
}

func TestDiff_CombinedChanges(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := shellWith("Instance", "https://example.com/asset/test-1", "")
	post := `{
		"modelType": "AssetAdministrationShell",
		"id": "https://example.com/aas/shell-1",
		"idShort": "RenamedShell",
		"assetInformation": {
			"assetKind": "Instance",
			"globalAssetId": "https://example.com/asset/test-2"
		},
		"submodels": [` + smRefJSON("https://example.com/sm/new") + `]
	}`

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 3 {
		t.Fatalf("expected 3 events (SmRefAdded, AssetInformationSet, AasUpdated), got %d", len(events))
	}
	if events[0].Type != event.SmRefAdded {
		t.Errorf("event 0 = %v, want SmRefAdded", events[0].Type)
	}
	if events[1].Type != event.AssetInformationSet {
		t.Errorf("event 1 = %v, want AssetInformationSet", events[1].Type)
	}
	if events[2].Type != event.AasUpdated {
		t.Errorf("event 2 = %v, want trailing AasUpdated", events[2].Type)
	}
}

func TestDiff_NoOpWriteFallsBackToAasUpdated(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := shellWith("Instance", "https://example.com/asset/test-1",
		smRefJSON("https://example.com/sm/a"))

	events := mapEvents(t, makeUpdateEventWithPreImage(doc, doc, wallTime))
	if len(events) != 1 {
		t.Fatalf("expected 1 fallback event, got %d", len(events))
	}
	if events[0].Type != event.AasUpdated {
		t.Errorf("Type = %v, want AasUpdated fallback", events[0].Type)
	}
}

func TestDiff_UndecodablePreImageFallsBack(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	post := shellWith("Instance", "https://example.com/asset/test-1", "")
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(shellJSONToBSONDoc(post))},
		// Pre-image the SDK rejects (assetInformation is mandatory).
		{Key: "fullDocumentBeforeChange", Value: bson.Raw(shellJSONToBSONDoc(`{"modelType": "AssetAdministrationShell"}`))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "wallTime", Value: wallTime},
	}

	events := mapEvents(t, fix)
	if len(events) != 1 {
		t.Fatalf("expected 1 fallback event, got %d", len(events))
	}
	if events[0].Type != event.AasUpdated {
		t.Errorf("Type = %v, want AasUpdated fallback", events[0].Type)
	}
}

func TestDelete_WithPreImageCarriesFullShell(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := shellWith("Instance", "https://example.com/asset/test-1", smRefJSON("https://example.com/sm/a"))
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "delete"},
		{Key: "fullDocumentBeforeChange", Value: bson.Raw(shellJSONToBSONDoc(doc))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/aas/shell-1"}}},
		{Key: "wallTime", Value: wallTime},
	}

	events := mapEvents(t, fix)
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Type != event.AasDeleted {
		t.Errorf("Type = %v, want AasDeleted", events[0].Type)
	}
	if events[0].AAS == nil || len(events[0].AAS.Submodels()) != 1 {
		t.Error("AasDeleted should carry the full pre-image shell including submodel refs")
	}
}
