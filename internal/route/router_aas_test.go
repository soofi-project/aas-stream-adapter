package route

import (
	"bytes"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// aasBeeElem builds an AAS-kind registration (the BEE lives in
// containingSubmodelID, observes the AAS identified by aasID) whose BEE
// idShort path is known, so change-mode routing can attach a `source`
// reference. Mirrors beeElem for the AAS-level observation case.
func aasBeeElem(containingSubmodelID, aasID, beePath, topic string) scanner.DiscoveredEventElement {
	e := aasElem(containingSubmodelID, aasID, topic)
	e.EventElementIDShortPath = beePath
	return e
}

// aasEv builds an AAS-level change event for the given AAS id.
func aasEv(aasID string, typ event.AasEventType) *event.AasEvent {
	return &event.AasEvent{
		Type:      typ,
		AAS:       aastypes.NewAssetAdministrationShell(aasID, aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Now(),
	}
}

func TestRoute_ChangeMode_AasEventRoutedToMatchingBEE(t *testing.T) {
	r := &AasRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}
	out := routeDests(t, r, aasEv("urn:aas:1", event.AasUpdated))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Topic != "aas/topic" {
		t.Errorf("Topic = %q, want aas/topic", out[0].Topic)
	}
	want := event.ModelReference("Submodel", "urn:sm:A", "SubmodelElement", "Events", "BasicEventElement", "Evt")
	if !reflect.DeepEqual(srcOf(t, out[0]), want) {
		t.Errorf("SourceReference = %v, want %v (the BEE lives in submodel A)", srcOf(t, out[0]), want)
	}
}

func TestRoute_ChangeMode_AasEvent_NoMatchForWrongAasID(t *testing.T) {
	r := &AasRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}
	if out := routeDests(t, r, aasEv("urn:aas:other", event.AasUpdated)); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
	// A submodel event carrying the AAS id as its submodel id must not match
	// either — the AAS-id keyspace is separate from the submodel-id keyspace,
	// so the submodel router sharing the Index finds nothing.
	sm := &BasicEventElementRouter{Index: r.Index}
	if out := routeDests(t, sm, smEvent("urn:aas:1")); len(out) != 0 {
		t.Errorf("Route(submodel urn:aas:1) = %v, want drop (empty)", out)
	}
}

func TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSourcesAAS(t *testing.T) {
	r := &AasRouter{Index: indexWith(
		aasBeeElem("urn:sm:A", "urn:aas:1", "Evt_1", "same/topic"),
		aasBeeElem("urn:sm:B", "urn:aas:1", "Evt_2", "same/topic"),
	)}
	out := routeDests(t, r, aasEv("urn:aas:1", event.SmRefAdded))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 events (one per BEE identity)", out)
	}
	src1 := srcOf(t, out[0])
	src2 := srcOf(t, out[1])
	if reflect.DeepEqual(src1, src2) {
		t.Errorf("both events carry the same source %v, want distinct BEE references", src1)
	}
}

func TestRoute_ChangeMode_DuplicateRegistrationCollapsesAAS(t *testing.T) {
	// The same BEE matched via two registrations towards the same destination
	// collapses into one event (same dedup semantics as submodel events).
	r := &AasRouter{Index: indexWith(
		aasBeeElem("urn:sm:A", "urn:aas:1", "Evt_1", "same/topic"),
		aasBeeElem("urn:sm:A", "urn:aas:1", "Evt_1", "same/topic"),
	)}
	out := routeDests(t, r, aasEv("urn:aas:1", event.AasUpdated))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 deduplicated event for the same BEE", out)
	}
}

func TestRoute_ChangeMode_AasEvent_NativeGranularityUntouched(t *testing.T) {
	// The AAS event is delivered as-is: same type, same shell, no translation.
	r := &AasRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}
	ev := aasEv("urn:aas:1", event.SmRefAdded)
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	got := out[0].Event.(*event.AasEvent)
	if got.Type != event.SmRefAdded {
		t.Errorf("Type = %v, want SmRefAdded (native granularity)", got.Type)
	}
	if got.AAS != ev.AAS {
		t.Errorf("AAS = %v, want the event's own shell", got.AAS)
	}
	// The original event must not be mutated by routing (the source reference
	// lives on a per-destination copy).
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is a copy, want the source's event shared unmodified")
	}
}

// TestRoute_PerspectiveObservable_DropsAasEvent is the explicit scope-boundary
// regression for this path: the observable perspective has no AAS-level
// lifecycle translation, so AAS events must keep dropping (and not panic).
func TestRoute_PerspectiveObservable_DropsAasEvent(t *testing.T) {
	r := &AasRouter{
		Index:       indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic")),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, aasEv("urn:aas:1", event.AasUpdated))
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop under observable perspective (no AAS lifecycle translation yet)", out)
	}
}

// The observable-perspective drop names the shell, so a drop is traceable per
// AAS (the bridge integration test waits on it), and an event without a shell
// still drops without a panic.
func TestRoute_PerspectiveObservable_DropLogNamesAAS(t *testing.T) {
	var buf bytes.Buffer
	r := &AasRouter{
		Index:       indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic")),
		Perspective: PerspectiveObservable,
		Log:         slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if out := routeDests(t, r, aasEv("urn:aas:1", event.AasDeleted)); len(out) != 0 {
		t.Fatalf("Route = %v, want drop under observable perspective", out)
	}
	if out := routeDests(t, r, &event.AasEvent{Type: event.AasUpdated, Timestamp: time.Now()}); len(out) != 0 {
		t.Fatalf("Route = %v, want drop for an event without a shell", out)
	}
	logs := buf.String()
	if !strings.Contains(logs, "under observable perspective") || !strings.Contains(logs, "aas_id=urn:aas:1") {
		t.Errorf("drop log = %q, want the observable drop with aas_id=urn:aas:1", logs)
	}
	if !strings.Contains(logs, `aas_id=""`) {
		t.Errorf("drop log = %q, want an empty aas_id for the event without a shell", logs)
	}
}

func TestRoute_ChangeMode_AasEvent_NilAAS(t *testing.T) {
	r := &AasRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}

	// An event without a shell carries no id to look up — drop, not panic.
	out := routeDests(t, r, &event.AasEvent{Type: event.AasUpdated, Timestamp: time.Now()})
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop for AAS event without an AAS", out)
	}

	// A typed-nil AasEvent must not panic either.
	var nilEv *event.AasEvent
	out = routeDests(t, r, nilEv)
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop for typed-nil AasEvent", out)
	}
}

// AAS events are never held for the route index Maintainer and nothing waits
// for the AAS pipeline, so AasRouter offers mirror.Run neither a barrier nor
// a routed confirmation: there is nothing to configure that could silently
// do nothing.
func TestAasRouter_HasNoCommitCoordination(t *testing.T) {
	var r mirror.Router = &AasRouter{Index: NewIndex()}
	if _, ok := r.(mirror.EventBarrier); ok {
		t.Error("AasRouter implements mirror.EventBarrier, want not")
	}
	if _, ok := r.(mirror.RoutedConfirmer); ok {
		t.Error("AasRouter implements mirror.RoutedConfirmer, want not")
	}
}

// AasRouter drops every event that is not an AAS event.
func TestAasRouter_DropsOtherEvents(t *testing.T) {
	r := &AasRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "sm/topic"),
		cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"),
	)}
	for _, ev := range []event.Event{smEvent("urn:sm:1"), cdEv("urn:cd:1", event.CdUpdated), stubOtherEvent{}} {
		if out := routeDests(t, r, ev); len(out) != 0 {
			t.Errorf("%T routed to %v, want drop", ev, out)
		}
	}
}

// stubOtherEvent is an event of no known entity.
type stubOtherEvent struct{}

func (stubOtherEvent) ChangeType() string    { return "OTHER" }
func (stubOtherEvent) OccurredAt() time.Time { return time.Time{} }

// TestAasChangeKindOf: aasChangeKindOf orders routed events by their native granularity, which
// differs from the wire change type for SmRefDeleted: it sorts as a delete so
// a reference removal precedes the additions of the same write, although it
// goes out as Updated.
func TestAasChangeKindOf(t *testing.T) {
	cases := []struct {
		typ  event.AasEventType
		want changeKind
	}{
		{event.AasCreated, kindCreated},
		{event.SmRefAdded, kindCreated},
		{event.AasDeleted, kindDeleted},
		{event.SmRefDeleted, kindDeleted},
		{event.AasUpdated, kindUpdated},
		{event.AssetInformationSet, kindUpdated},
	}
	for _, tc := range cases {
		t.Run(tc.typ.String(), func(t *testing.T) {
			if got := aasChangeKindOf(tc.typ); got != tc.want {
				t.Errorf("aasChangeKindOf(%s) = %v, want %v", tc.typ, got, tc.want)
			}
		})
	}
}

// An added submodel reference sorts as a create (TestAasChangeKindOf) but is
// an update of the existing shell on the wire (aasChangeSemantic): a BEE
// restricted to updates receives it and one restricted to creates does not,
// so sourceSemanticId and changeType agree.
func TestRoute_AasEvent_SubmodelRefAddedIsAnUpdate(t *testing.T) {
	onUpdate := aasBeeElem("urn:sm:A", "urn:aas:1", "OnUpdate", "aas/topic")
	onUpdate.SemanticID = semRefMap(event.IRIChangeTypeUpdated)
	onCreate := aasBeeElem("urn:sm:A", "urn:aas:1", "OnCreate", "aas/topic")
	onCreate.SemanticID = semRefMap(event.IRIChangeTypeCreated)
	r := &AasRouter{Index: indexWith(onUpdate, onCreate)}

	out := routeDests(t, r, aasEv("urn:aas:1", event.SmRefAdded))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want exactly the update-restricted BEE", out)
	}
	if got := event.ObservableReferenceID(srcOf(t, out[0])); got != "urn:sm:A/OnUpdate" {
		t.Errorf("routed to %s, want urn:sm:A/OnUpdate", got)
	}
}

// An AAS event is filtered by the kind it carries on the wire, not the kind it
// sorts by: a removed submodel reference sorts as a delete but is an update of
// the shell, so a BEE restricted to updates receives it and one restricted to
// deletes does not.
func TestRoute_AasEvent_ChangeTypeRestrictionUsesWireKind(t *testing.T) {
	onUpdate := aasBeeElem("urn:sm:A", "urn:aas:1", "OnUpdate", "aas/topic")
	onUpdate.SemanticID = semRefMap(event.IRIChangeTypeUpdated)
	onDelete := aasBeeElem("urn:sm:A", "urn:aas:1", "OnDelete", "aas/topic")
	onDelete.SemanticID = semRefMap(event.IRIChangeTypeDeleted)
	r := &AasRouter{Index: indexWith(onUpdate, onDelete)}

	out := routeDests(t, r, aasEv("urn:aas:1", event.SmRefDeleted))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want exactly the update-restricted BEE", out)
	}
	got := event.ObservableReferenceID(srcOf(t, out[0]))
	if got != "urn:sm:A/OnUpdate" {
		t.Errorf("routed to %s, want urn:sm:A/OnUpdate", got)
	}
}
