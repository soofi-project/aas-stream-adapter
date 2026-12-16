package submodel

import (
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// makeUpdateEventWithPreImage builds a synthetic "update" change event that
// carries both fullDocument (post) and fullDocumentBeforeChange (pre), as a
// change stream opened with fullDocumentBeforeChange delivers when
// changeStreamPreAndPostImages is enabled on the collection.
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
	evs, err := mapChangeEvents(mustBSONMarshal(fixture), nil, mapOptions{})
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
// mirror mode must keep reporting every observed change.
func TestDiff_NoOpWriteInWholeEntityModeStillEmitsSmUpdated(t *testing.T) {
	wallTime := time.Date(2026, 7, 10, 9, 0, 0, 0, time.UTC)
	doc := submodelWithElements(propJSON("Temperature", "20"))

	evs, err := mapChangeEvents(mustBSONMarshal(makeUpdateEventWithPreImage(doc, doc, wallTime)), nil, mapOptions{wholeEntity: true})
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

	evs, err := mapChangeEvents(mustBSONMarshal(makeUpdateEventWithPreImage(pre, post, wallTime)), nil, mapOptions{wholeEntity: true})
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

// mapEventsWith is mapEvents with explicit options.
func mapEventsWith(t *testing.T, fixture bson.D, opts mapOptions) []*event.SubmodelEvent {
	t.Helper()
	evs, err := mapChangeEvents(mustBSONMarshal(fixture), nil, opts)
	if err != nil {
		t.Fatalf("mapChangeEvents returned error: %v", err)
	}
	out := make([]*event.SubmodelEvent, len(evs))
	for i, ev := range evs {
		out[i] = ev.(*event.SubmodelEvent)
	}
	return out
}

// TestDiff_AttachPostImage: with the observable perspective's option, every
// element event of the expansion -- delete, create and update -- carries the
// submodel as this change left it; without it, none does.
func TestDiff_AttachPostImage(t *testing.T) {
	wallTime := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20") + "," + propJSON("Pressure", "1000"))
	post := submodelWithElements(propJSON("Temperature", "21") + "," + propJSON("Humidity", "40"))
	fixture := makeUpdateEventWithPreImage(pre, post, wallTime)

	with := mapEventsWith(t, fixture, mapOptions{attachPostImage: true})
	if len(with) != 3 {
		t.Fatalf("got %d events, want 3 (delete, create, update)", len(with))
	}
	seen := map[event.SubmodelEventType]bool{}
	for _, ev := range with {
		seen[ev.Type] = true
		if ev.Submodel == nil {
			t.Fatalf("%s %s: no post-image attached", ev.Type, ev.ElementIDShortPath)
		}
		if ev.Submodel.ID() != "https://example.com/sm/submodel-1" {
			t.Errorf("%s: post-image id = %s", ev.Type, ev.Submodel.ID())
		}
		// The post-image is the state after the change: Pressure gone,
		// Humidity added, Temperature at its new value.
		got := map[string]string{}
		for _, el := range ev.Submodel.SubmodelElements() {
			if p, ok := el.(aastypes.IProperty); ok && p.Value() != nil {
				got[*p.IDShort()] = *p.Value()
			}
		}
		want := map[string]string{"Temperature": "21", "Humidity": "40"}
		if len(got) != len(want) || got["Temperature"] != "21" || got["Humidity"] != "40" {
			t.Errorf("%s: post-image elements = %v, want %v", ev.Type, got, want)
		}
	}
	for _, typ := range []event.SubmodelEventType{event.SmeDeleted, event.SmeCreated, event.SmeUpdated} {
		if !seen[typ] {
			t.Errorf("no %s event", typ)
		}
	}

	for _, ev := range mapEventsWith(t, fixture, mapOptions{}) {
		if ev.Submodel != nil {
			t.Errorf("%s %s: post-image attached without the option", ev.Type, ev.ElementIDShortPath)
		}
	}
}

// TestDiff_AttachPostImageKeepsNonElementUpdate: the trailing SmUpdated of a
// non-element change carries the whole submodel in either mode.
func TestDiff_AttachPostImageKeepsNonElementUpdate(t *testing.T) {
	wallTime := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	pre := submodelWithElements(propJSON("Temperature", "20"))
	post := strings.Replace(submodelWithElements(propJSON("Temperature", "21")), `"TestSubmodel"`, `"Renamed"`, 1)
	evs := mapEventsWith(t, makeUpdateEventWithPreImage(pre, post, wallTime), mapOptions{attachPostImage: true})
	if len(evs) != 2 || evs[0].Type != event.SmeUpdated || evs[1].Type != event.SmUpdated {
		t.Fatalf("events = %v, want SME_UPDATED then SM_UPDATED", evs)
	}
	if evs[1].Submodel == nil || evs[0].Submodel != evs[1].Submodel {
		t.Errorf("element event and trailing SmUpdated must share the post-image")
	}
}

// A nil element cannot be keyed: diffEvents reports that expansion is not
// possible (the caller then emits the whole-entity fallback) instead of
// panicking in the SDK's jsonization, which dereferences every element.
func TestDiff_NilElementRefusesExpansion(t *testing.T) {
	prop := func(v string) aastypes.ISubmodelElement {
		p := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
		id := "Temperature"
		p.SetIDShort(&id)
		p.SetValue(&v)
		return p
	}
	pre := aastypes.NewSubmodel("urn:sm:1")
	pre.SetSubmodelElements([]aastypes.ISubmodelElement{prop("20")})
	post := aastypes.NewSubmodel("urn:sm:1")
	post.SetSubmodelElements([]aastypes.ISubmodelElement{prop("21"), nil})

	events, err := diffEvents(pre, post, time.Now(), false)
	if err == nil {
		t.Fatalf("diffEvents = %v, nil; want an error so the caller falls back", events)
	}
}

// A PATCH of a leaf inside a container is reported at the leaf, with the leaf
// as payload and the container typed in its reference keys; the unchanged
// sibling and the container itself get no event (#333).
func TestDiff_NestedLeafUpdateAtTheLeaf(t *testing.T) {
	pre := submodelWithElements(smcJSON("Container", propJSON("Prop1", "before"), propJSON("Prop2", "same")))
	post := submodelWithElements(smcJSON("Container", propJSON("Prop1", "after"), propJSON("Prop2", "same")))
	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, time.Now()))
	if len(events) != 1 {
		t.Fatalf("got %d events, want one at Container.Prop1", len(events))
	}
	ev := events[0]
	if ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "Container.Prop1" {
		t.Fatalf("event = %v %q, want SmeUpdated Container.Prop1", ev.Type, ev.ElementIDShortPath)
	}
	if ev.Element == nil || *ev.Element.IDShort() != "Prop1" {
		t.Fatalf("payload element = %v, want Prop1", ev.Element)
	}
	if len(ev.AncestorKeyTypes) != 1 || ev.AncestorKeyTypes[0] != "SubmodelElementCollection" {
		t.Errorf("AncestorKeyTypes = %v, want [SubmodelElementCollection]", ev.AncestorKeyTypes)
	}
}

// A child deleted from a container is one delete at the child, typed and
// described from the pre-image; a container deleted with its children is one
// delete at the container.
func TestDiff_NestedDeletes(t *testing.T) {
	pre := submodelWithElements(smcJSON("Container", propJSON("Prop1", "x"), propJSON("Prop2", "y")) + "," +
		smcJSON("Gone", propJSON("A", "1"), propJSON("B", "2")))
	post := submodelWithElements(smcJSON("Container", propJSON("Prop2", "y")))
	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, time.Now()))
	if len(events) != 2 {
		t.Fatalf("got %d events, want deletes of Container.Prop1 and Gone", len(events))
	}
	if events[0].Type != event.SmeDeleted || events[0].ElementIDShortPath != "Container.Prop1" {
		t.Errorf("event 0 = %v %q, want SmeDeleted Container.Prop1", events[0].Type, events[0].ElementIDShortPath)
	}
	if events[0].PriorElement == nil || len(events[0].AncestorKeyTypes) != 1 {
		t.Errorf("nested delete lacks its prior element or ancestor types: %+v", events[0])
	}
	if events[1].Type != event.SmeDeleted || events[1].ElementIDShortPath != "Gone" {
		t.Errorf("event 1 = %v %q, want SmeDeleted Gone", events[1].Type, events[1].ElementIDShortPath)
	}
}

// A type change under the same path is a delete followed by a create, as on
// PostgreSQL.
func TestDiff_TypeChangeIsDeleteThenCreate(t *testing.T) {
	pre := submodelWithElements(smcJSON("Container", smcJSON("X", propJSON("Child", "1"))))
	post := submodelWithElements(smcJSON("Container", propJSON("X", "1")))
	events := mapEvents(t, makeUpdateEventWithPreImage(pre, post, time.Now()))
	if len(events) != 2 || events[0].Type != event.SmeDeleted || events[1].Type != event.SmeCreated ||
		events[0].ElementIDShortPath != "Container.X" || events[1].ElementIDShortPath != "Container.X" {
		t.Fatalf("events = %+v, want SmeDeleted then SmeCreated at Container.X", events)
	}
	if events[1].Element == nil || events[1].Element.ModelType() != aastypes.ModelTypeProperty {
		t.Errorf("created payload = %v, want the new Property", events[1].Element)
	}
}

// smcListJSON is a SubmodelElementList of collections, each item holding the
// Property p with the given value.
func smcListJSON(idShort string, vals ...string) string {
	items := make([]string, len(vals))
	for i, v := range vals {
		items[i] = `{"modelType": "SubmodelElementCollection", "value": [` + propJSON("p", v) + `]}`
	}
	return `{"modelType": "SubmodelElementList", "idShort": "` + idShort +
		`", "typeValueListElement": "SubmodelElementCollection", "value": [` + strings.Join(items, ",") + `]}`
}

// entityJSON is a self-managed Entity with the given statements.
func entityJSON(idShort string, statements ...string) string {
	return `{"modelType": "Entity", "idShort": "` + idShort + `", "entityType": "SelfManagedEntity", ` +
		`"globalAssetId": "urn:asset:1", "statements": [` + strings.Join(statements, ",") + `]}`
}

// describeEvents renders events as "TYPE path payloadModelType [ancestor
// key types]" for compact assertions.
func describeEvents(evs []*event.SubmodelEvent) []string {
	out := make([]string, len(evs))
	for i, ev := range evs {
		mt := "-"
		if ev.Element != nil {
			mt = aasref.ModelTypeKeyType(ev.Element.ModelType())
		}
		out[i] = ev.Type.String() + " " + ev.ElementIDShortPath + " " + mt + " " + strings.Join(ev.AncestorKeyTypes, ",")
	}
	return out
}

// Collections and lists nested in each other, as the change perspective
// reports them (#333): a list is atomic, so every change inside it is one
// update of the list with the whole list as payload; a collection or entity
// is descended, so a change inside it is reported at the changed element.
func TestDiff_CollectionsAndListsNested(t *testing.T) {
	described := `{"modelType": "SubmodelElementCollection", "idShort": "C", ` +
		`"description": [{"language": "en", "text": "new"}], "value": [` + propJSON("x", "2") + `]}`
	for _, c := range []struct {
		name      string
		pre, post string
		want      []string
	}{
		{"leaf two collections deep",
			smcJSON("A", smcJSON("B", propJSON("p", "1"))), smcJSON("A", smcJSON("B", propJSON("p", "2"))),
			[]string{"SME_UPDATED A.B.p Property SubmodelElementCollection,SubmodelElementCollection"}},
		{"collection inside a list item",
			smcListJSON("L", "a", "b"), smcListJSON("L", "x", "b"),
			[]string{"SME_UPDATED L SubmodelElementList "}},
		{"list item deleted",
			smcListJSON("L", "a", "b"), smcListJSON("L", "b"),
			[]string{"SME_UPDATED L SubmodelElementList "}},
		{"list item prepended",
			smcListJSON("L", "a", "b"), smcListJSON("L", "z", "a", "b"),
			[]string{"SME_UPDATED L SubmodelElementList "}},
		{"list inside a collection",
			smcJSON("C", smcListJSON("L", "a")), smcJSON("C", smcListJSON("L", "a", "b")),
			[]string{"SME_UPDATED C.L SubmodelElementList SubmodelElementCollection"}},
		{"first child of an empty collection",
			smcJSON("C"), smcJSON("C", propJSON("x", "1")),
			[]string{"SME_CREATED C.x Property SubmodelElementCollection"}},
		{"own attributes and a child",
			smcJSON("C", propJSON("x", "1")), described,
			[]string{"SME_UPDATED C SubmodelElementCollection ", "SME_UPDATED C.x Property SubmodelElementCollection"}},
		{"collection replaced by a list",
			smcJSON("C", propJSON("p", "1")), smcListJSON("C", "1"),
			[]string{"SME_DELETED C - ", "SME_CREATED C SubmodelElementList "}},
		{"entity statement",
			entityJSON("E", propJSON("s", "1")), entityJSON("E", propJSON("s", "2")),
			[]string{"SME_UPDATED E.s Property Entity"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			events := mapEvents(t, makeUpdateEventWithPreImage(submodelWithElements(c.pre), submodelWithElements(c.post), time.Now()))
			if got := describeEvents(events); strings.Join(got, "|") != strings.Join(c.want, "|") {
				t.Fatalf("events =\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(c.want, "\n  "))
			}
		})
	}
}
