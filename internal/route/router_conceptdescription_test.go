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

// cdBeeElem builds a ConceptDescription-kind registration (the BEE lives in
// containingSubmodelID, observes the ConceptDescription identified by cdID)
// whose BEE idShort path is known, so change-mode routing can attach a
// `source` reference. Mirrors aasBeeElem for the ConceptDescription-level
// observation case.
func cdBeeElem(containingSubmodelID, cdID, beePath, topic string) scanner.DiscoveredEventElement {
	e := cdElem(containingSubmodelID, cdID, topic)
	e.EventElementIDShortPath = beePath
	return e
}

// cdEv builds a ConceptDescription-level change event for the given CD id.
func cdEv(cdID string, typ event.ConceptDescriptionEventType) *event.ConceptDescriptionEvent {
	return &event.ConceptDescriptionEvent{
		Type:               typ,
		ConceptDescription: aastypes.NewConceptDescription(cdID),
		Timestamp:          time.Now(),
	}
}

func TestRoute_ChangeMode_CdEventRoutedToMatchingBEE(t *testing.T) {
	r := &ConceptDescriptionRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Topic != "cd/topic" {
		t.Errorf("Topic = %q, want cd/topic", out[0].Topic)
	}
	want := event.ModelReference("Submodel", "urn:sm:A", "SubmodelElement", "Events", "BasicEventElement", "Evt")
	if !reflect.DeepEqual(srcOf(t, out[0]), want) {
		t.Errorf("SourceReference = %v, want %v (the BEE lives in submodel A)", srcOf(t, out[0]), want)
	}
}

func TestRoute_ChangeMode_CdEvent_NoMatchForWrongCdID(t *testing.T) {
	r := &ConceptDescriptionRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}
	if out := routeDests(t, r, cdEv("urn:cd:other", event.CdUpdated)); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
	// A submodel event carrying the CD id as its submodel id must not match
	// either — the CD-id keyspace is separate from the submodel-id keyspace,
	// so the submodel router sharing the Index finds nothing.
	sm := &BasicEventElementRouter{Index: r.Index}
	if out := routeDests(t, sm, smEvent("urn:cd:1")); len(out) != 0 {
		t.Errorf("Route(submodel urn:cd:1) = %v, want drop (empty)", out)
	}
}

func TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSourcesCD(t *testing.T) {
	r := &ConceptDescriptionRouter{Index: indexWith(
		cdBeeElem("urn:sm:A", "urn:cd:1", "Evt_1", "same/topic"),
		cdBeeElem("urn:sm:B", "urn:cd:1", "Evt_2", "same/topic"),
	)}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 events (one per BEE identity)", out)
	}
	src1 := srcOf(t, out[0])
	src2 := srcOf(t, out[1])
	if reflect.DeepEqual(src1, src2) {
		t.Errorf("both events carry the same source %v, want distinct BEE references", src1)
	}
}

func TestRoute_ChangeMode_DuplicateRegistrationCollapsesCD(t *testing.T) {
	// The same BEE matched via two registrations towards the same destination
	// collapses into one event (same dedup semantics as submodel/AAS events).
	r := &ConceptDescriptionRouter{Index: indexWith(
		cdBeeElem("urn:sm:A", "urn:cd:1", "Evt_1", "same/topic"),
		cdBeeElem("urn:sm:A", "urn:cd:1", "Evt_1", "same/topic"),
	)}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 deduplicated event for the same BEE", out)
	}
}

func TestRoute_ChangeMode_CdEvent_NativeGranularityUntouched(t *testing.T) {
	// The CD event is delivered as-is: same type, same ConceptDescription, no
	// translation.
	r := &ConceptDescriptionRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}
	ev := cdEv("urn:cd:1", event.CdCreated)
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	got := out[0].Event.(*event.ConceptDescriptionEvent)
	if got.Type != event.CdCreated {
		t.Errorf("Type = %v, want CdCreated (native granularity)", got.Type)
	}
	if got.ConceptDescription != ev.ConceptDescription {
		t.Errorf("ConceptDescription = %v, want the event's own ConceptDescription", got.ConceptDescription)
	}
	// The original event must not be mutated by routing (the source reference
	// lives on a per-destination copy).
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is a copy, want the source's event shared unmodified")
	}
}

// TestRoute_PerspectiveObservable_DropsCdEvent is the explicit scope-boundary
// regression for this path: the observable perspective has no
// ConceptDescription-level lifecycle translation, so CD events must keep
// dropping (and not panic).
func TestRoute_PerspectiveObservable_DropsCdEvent(t *testing.T) {
	r := &ConceptDescriptionRouter{
		Index:       indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic")),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop under observable perspective (no CD lifecycle translation yet)", out)
	}
}

// The observable-perspective drop names the ConceptDescription, like the AAS
// router's, and an event without one still drops without a panic.
func TestRoute_PerspectiveObservable_DropLogNamesCD(t *testing.T) {
	var buf bytes.Buffer
	r := &ConceptDescriptionRouter{
		Index:       indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic")),
		Perspective: PerspectiveObservable,
		Log:         slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if out := routeDests(t, r, cdEv("urn:cd:1", event.CdDeleted)); len(out) != 0 {
		t.Fatalf("Route = %v, want drop under observable perspective", out)
	}
	if out := routeDests(t, r, &event.ConceptDescriptionEvent{Type: event.CdUpdated, Timestamp: time.Now()}); len(out) != 0 {
		t.Fatalf("Route = %v, want drop for an event without a ConceptDescription", out)
	}
	logs := buf.String()
	if !strings.Contains(logs, "under observable perspective") || !strings.Contains(logs, "cd_id=urn:cd:1") {
		t.Errorf("drop log = %q, want the observable drop with cd_id=urn:cd:1", logs)
	}
	if !strings.Contains(logs, `cd_id=""`) {
		t.Errorf("drop log = %q, want an empty cd_id for the event without a ConceptDescription", logs)
	}
}

func TestRoute_ChangeMode_CdEvent_NilConceptDescription(t *testing.T) {
	r := &ConceptDescriptionRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}

	// An event without a ConceptDescription carries no id to look up — drop,
	// not panic.
	out := routeDests(t, r, &event.ConceptDescriptionEvent{Type: event.CdUpdated, Timestamp: time.Now()})
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop for CD event without a ConceptDescription", out)
	}

	// A typed-nil ConceptDescriptionEvent must not panic either.
	var nilEv *event.ConceptDescriptionEvent
	out = routeDests(t, r, nilEv)
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop for typed-nil ConceptDescriptionEvent", out)
	}
}

// Like AasRouter, ConceptDescriptionRouter offers mirror.Run neither a
// barrier nor a routed confirmation.
func TestConceptDescriptionRouter_HasNoCommitCoordination(t *testing.T) {
	var r mirror.Router = &ConceptDescriptionRouter{Index: NewIndex()}
	if _, ok := r.(mirror.EventBarrier); ok {
		t.Error("ConceptDescriptionRouter implements mirror.EventBarrier, want not")
	}
	if _, ok := r.(mirror.RoutedConfirmer); ok {
		t.Error("ConceptDescriptionRouter implements mirror.RoutedConfirmer, want not")
	}
}

// ConceptDescriptionRouter drops every event that is not a
// ConceptDescription event.
func TestConceptDescriptionRouter_DropsOtherEvents(t *testing.T) {
	r := &ConceptDescriptionRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "sm/topic"),
		aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"),
	)}
	for _, ev := range []event.Event{smEvent("urn:sm:1"), aasEv("urn:aas:1", event.AasUpdated), stubOtherEvent{}} {
		if out := routeDests(t, r, ev); len(out) != 0 {
			t.Errorf("%T routed to %v, want drop", ev, out)
		}
	}
}

// A ConceptDescription BEE restricted to one change type receives only that
// kind: each kind reaches exactly its own BEE.
func TestRoute_CdEvent_ChangeTypeRestriction(t *testing.T) {
	onCreate := cdBeeElem("urn:sm:A", "urn:cd:1", "OnCreate", "cd/topic")
	onCreate.SemanticID = semRefMap(DiscussionPaperEventCreate)
	onUpdate := cdBeeElem("urn:sm:A", "urn:cd:1", "OnUpdate", "cd/topic")
	onUpdate.SemanticID = semRefMap(DiscussionPaperEventUpdate)
	onDelete := cdBeeElem("urn:sm:A", "urn:cd:1", "OnDelete", "cd/topic")
	onDelete.SemanticID = semRefMap(DiscussionPaperEventDelete)
	r := &ConceptDescriptionRouter{Index: indexWith(onCreate, onUpdate, onDelete)}

	for typ, want := range map[event.ConceptDescriptionEventType]string{
		event.CdCreated: "urn:sm:A/OnCreate",
		event.CdUpdated: "urn:sm:A/OnUpdate",
		event.CdDeleted: "urn:sm:A/OnDelete",
	} {
		out := routeDests(t, r, cdEv("urn:cd:1", typ))
		if len(out) != 1 {
			t.Fatalf("%v: Route = %v, want exactly one BEE", typ, out)
		}
		if got := event.ObservableReferenceID(srcOf(t, out[0])); got != want {
			t.Errorf("%v routed to %s, want %s", typ, got, want)
		}
	}
}
