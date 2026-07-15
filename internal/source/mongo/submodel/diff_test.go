package submodel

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
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(postJSON))},
		{Key: "fullDocumentBeforeChange", Value: bson.Raw(submodelJSONToBSONDoc(preJSON))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1719000000, I: 1}},
		{Key: "wallTime", Value: wallTime},
	}
}

func submodelWithElements(elements string) string {
	return `{
		"modelType": "Submodel",
		"id": "https://example.com/sm/submodel-1",
		"idShort": "TestSubmodel",
		"submodelElements": [` + elements + `]
	}`
}

func propJSON(idShort, value string) string {
	return `{"modelType": "Property", "idShort": "` + idShort + `", "valueType": "xs:string", "value": "` + value + `"}`
}

func mapEvents(t *testing.T, fixture bson.D) []*event.SubmodelEvent {
	t.Helper()
	evs, err := mapChangeEvents(mustBSONMarshal(fixture), nil, false)
	if err != nil {
		t.Fatalf("mapChangeEvents returned error: %v", err)
	}
	out := make([]*event.SubmodelEvent, len(evs))
	for i, ev := range evs {
		smEv, ok := ev.(*event.SubmodelEvent)
		if !ok {
			t.Fatalf("event %d: expected *event.SubmodelEvent, got %T", i, ev)
		}
		out[i] = smEv
	}
	return out
}

func TestDiff_ElementCreatedUpdatedDeleted(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20") + "," + propJSON("Pressure", "1000"))
	post := submodelWithElements(propJSON("Temperature", "21") + "," + propJSON("Humidity", "55"))

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 3 {
		t.Fatalf("expected 3 events (deleted, created, updated), got %d", len(events))
	}

	// Deterministic order: deletions, creations, updates.
	if events[0].Type != event.SmeDeleted || events[0].ElementIDShortPath != "Pressure" {
		t.Errorf("event 0 = %v %q, want SmeDeleted Pressure", events[0].Type, events[0].ElementIDShortPath)
	}
	if events[1].Type != event.SmeCreated || events[1].ElementIDShortPath != "Humidity" {
		t.Errorf("event 1 = %v %q, want SmeCreated Humidity", events[1].Type, events[1].ElementIDShortPath)
	}
	if events[1].Element == nil {
		t.Error("SmeCreated event carries no Element payload")
	}
	if events[2].Type != event.SmeUpdated || events[2].ElementIDShortPath != "Temperature" {
		t.Errorf("event 2 = %v %q, want SmeUpdated Temperature", events[2].Type, events[2].ElementIDShortPath)
	}
	if events[2].Element == nil {
		t.Error("SmeUpdated event carries no Element payload")
	}
	for i, ev := range events {
		if ev.SubmodelID != "https://example.com/sm/submodel-1" {
			t.Errorf("event %d: SubmodelID = %q", i, ev.SubmodelID)
		}
		if !ev.Timestamp.Equal(wallTime) {
			t.Errorf("event %d: Timestamp = %v, want %v", i, ev.Timestamp, wallTime)
		}
	}
}

func TestDiff_NonElementChangeEmitsSmUpdated(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20"))
	post := `{
		"modelType": "Submodel",
		"id": "https://example.com/sm/submodel-1",
		"idShort": "RenamedSubmodel",
		"submodelElements": [` + propJSON("Temperature", "20") + `]
	}`

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated", events[0].Type)
	}
	if events[0].Submodel == nil {
		t.Fatal("SmUpdated event carries no Submodel payload")
	}
}

func TestDiff_ElementAndNonElementChange(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20"))
	post := `{
		"modelType": "Submodel",
		"id": "https://example.com/sm/submodel-1",
		"idShort": "RenamedSubmodel",
		"submodelElements": [` + propJSON("Temperature", "21") + `]
	}`

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 2 {
		t.Fatalf("expected 2 events (SmeUpdated + SmUpdated), got %d", len(events))
	}
	if events[0].Type != event.SmeUpdated || events[0].ElementIDShortPath != "Temperature" {
		t.Errorf("event 0 = %v %q, want SmeUpdated Temperature", events[0].Type, events[0].ElementIDShortPath)
	}
	if events[1].Type != event.SmUpdated {
		t.Errorf("event 1 = %v, want trailing SmUpdated", events[1].Type)
	}
}

func TestDiff_NoOpWriteEmitsNoEvent(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := submodelWithElements(propJSON("Temperature", "20"))

	events := mapEvents(t, makeUpdateEventWithPreImage(doc, doc, wallTime))
	if len(events) != 0 {
		t.Fatalf("expected 0 events for a true no-op, got %d (%v)", len(events), events)
	}
}

// A no-op still emits the whole-entity SmUpdated when differential expansion
// is switched off: suppression is a property of the diff, not of the write, so
// mirror mode must keep reporting every observed change (#108).
func TestDiff_NoOpWriteInWholeEntityModeStillEmitsSmUpdated(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := submodelWithElements(propJSON("Temperature", "20"))

	evs, err := mapChangeEvents(mustBSONMarshal(makeUpdateEventWithPreImage(doc, doc, wallTime)), nil, true)
	if err != nil {
		t.Fatalf("mapChangeEvents returned error: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("expected 1 whole-entity event for a no-op in mirror mode, got %d", len(evs))
	}
	smEv := evs[0].(*event.SubmodelEvent)
	if smEv.Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated", smEv.Type)
	}
	if smEv.Submodel == nil {
		t.Error("whole-entity SmUpdated carries no Submodel payload")
	}
}

// Without a pre-image the diff cannot run, so even a write that happens to be
// a no-op falls back to SmUpdated. This is the "never swallow a change we
// could not inspect" half of the contract — the counterpart to
// TestDiff_NoOpWriteEmitsNoEvent, which pins the suppression itself.
func TestDiff_NoOpWriteWithoutPreImageFallsBack(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := submodelWithElements(propJSON("Temperature", "20"))
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(doc))},
		// No fullDocumentBeforeChange: pre-images not enabled on the collection.
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "wallTime", Value: wallTime},
	}

	events := mapEvents(t, fix)
	if len(events) != 1 {
		t.Fatalf("expected 1 fallback event, got %d", len(events))
	}
	if events[0].Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated fallback", events[0].Type)
	}
	if events[0].Submodel == nil {
		t.Error("fallback SmUpdated carries no Submodel payload")
	}
}

func TestDiff_ElementWithoutIDShortFallsBack(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20"))
	post := submodelWithElements(`{"modelType": "Property", "valueType": "xs:string", "value": "21"}`)

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 1 {
		t.Fatalf("expected 1 fallback event, got %d", len(events))
	}
	if events[0].Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated fallback", events[0].Type)
	}
}

func TestDiff_UndecodablePreImageFallsBack(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	post := submodelWithElements(propJSON("Temperature", "21"))
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "update"},
		{Key: "fullDocument", Value: bson.Raw(submodelJSONToBSONDoc(post))},
		// Pre-image that the SDK rejects (not a valid Submodel document).
		{Key: "fullDocumentBeforeChange", Value: bson.Raw(submodelJSONToBSONDoc(`{"modelType": "Submodel"}`))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "wallTime", Value: wallTime},
	}

	events := mapEvents(t, fix)
	if len(events) != 1 {
		t.Fatalf("expected 1 fallback event, got %d", len(events))
	}
	if events[0].Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated fallback", events[0].Type)
	}
}

func TestDelete_WithPreImageCarriesFullSubmodel(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := submodelWithElements(propJSON("Temperature", "20"))
	fix := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "tok"}}},
		{Key: "operationType", Value: "delete"},
		{Key: "fullDocumentBeforeChange", Value: bson.Raw(submodelJSONToBSONDoc(doc))},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "https://example.com/sm/submodel-1"}}},
		{Key: "wallTime", Value: wallTime},
	}

	events := mapEvents(t, fix)
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Type != event.SmDeleted {
		t.Errorf("Type = %v, want SmDeleted", events[0].Type)
	}
	if events[0].Submodel == nil || len(events[0].Submodel.SubmodelElements()) != 1 {
		t.Error("SmDeleted should carry the full pre-image submodel including its elements")
	}
}

func TestDiff_DuplicateIDShortFallsBack(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20"))
	post := submodelWithElements(propJSON("Temperature", "21") + "," + propJSON("Temperature", "22"))

	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, wallTime))
	if len(events) != 1 {
		t.Fatalf("expected 1 fallback event, got %d", len(events))
	}
	if events[0].Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated fallback", events[0].Type)
	}
}

func TestWholeEntityModeSkipsDiff(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20"))
	post := submodelWithElements(propJSON("Temperature", "21"))

	evs, err := mapChangeEvents(mustBSONMarshal(makeUpdateEventWithPreImage(pre, post, wallTime)), nil, true)
	if err != nil {
		t.Fatalf("mapChangeEvents returned error: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("expected 1 whole-entity event, got %d", len(evs))
	}
	smEv := evs[0].(*event.SubmodelEvent)
	if smEv.Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated (differential expansion disabled)", smEv.Type)
	}
	if smEv.Submodel == nil {
		t.Error("whole-entity SmUpdated carries no Submodel payload")
	}
}
