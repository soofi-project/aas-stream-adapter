package route

import (
	"context"
	"reflect"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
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
	r := &BasicEventElementRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Topic != "cd/topic" {
		t.Errorf("Topic = %q, want cd/topic", out[0].Topic)
	}
	got := out[0].Event.(*event.ConceptDescriptionEvent)
	want := event.ModelReference("Submodel", "urn:sm:A", "SubmodelElement", "Events", "BasicEventElement", "Evt")
	if !reflect.DeepEqual(got.SourceReference, want) {
		t.Errorf("SourceReference = %v, want %v (the BEE lives in submodel A)", got.SourceReference, want)
	}
}

func TestRoute_ChangeMode_CdEvent_NoMatchForWrongCdID(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}
	if out := routeDests(t, r, cdEv("urn:cd:other", event.CdUpdated)); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
	// A submodel event carrying the CD id as its submodel id must not match
	// either — the CD-id keyspace is separate from the submodel-id keyspace.
	if out := routeDests(t, r, smEvent("urn:cd:1")); len(out) != 0 {
		t.Errorf("Route(submodel urn:cd:1) = %v, want drop (empty)", out)
	}
}

func TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSourcesCD(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		cdBeeElem("urn:sm:A", "urn:cd:1", "Evt_1", "same/topic"),
		cdBeeElem("urn:sm:B", "urn:cd:1", "Evt_2", "same/topic"),
	)}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 events (one per BEE identity)", out)
	}
	src1 := out[0].Event.(*event.ConceptDescriptionEvent).SourceReference
	src2 := out[1].Event.(*event.ConceptDescriptionEvent).SourceReference
	if reflect.DeepEqual(src1, src2) {
		t.Errorf("both events carry the same source %v, want distinct BEE references", src1)
	}
}

func TestRoute_ChangeMode_DuplicateRegistrationCollapsesCD(t *testing.T) {
	// The same BEE matched via two registrations towards the same destination
	// collapses into one event (same dedup semantics as submodel/AAS events).
	r := &BasicEventElementRouter{Index: indexWith(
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
	r := &BasicEventElementRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}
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
	if ev.SourceReference != nil {
		t.Errorf("original event mutated: source=%v", ev.SourceReference)
	}
}

// TestRoute_PerspectiveObservable_DropsCdEvent is the explicit scope-boundary
// regression for this path: the observable perspective has no
// ConceptDescription-level lifecycle translation, so CD events must keep
// dropping (and not panic).
func TestRoute_PerspectiveObservable_DropsCdEvent(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:       indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic")),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, cdEv("urn:cd:1", event.CdUpdated))
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop under observable perspective (no CD lifecycle translation yet)", out)
	}
}

func TestRoute_ChangeMode_CdEvent_NilConceptDescription(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic"))}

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

// Await must be a no-op for ConceptDescription events even with a Barrier
// configured: the barrier only gates SmCreated/SmUpdated, and a CD event must
// neither block nor error on it.
func TestAwait_CdEvent_NoOp(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:   indexWith(cdBeeElem("urn:sm:A", "urn:cd:1", "Events.Evt", "cd/topic")),
		Barrier: NewWatermark(numericCompare),
	}
	if err := r.Await(context.Background(), cdEv("urn:cd:1", event.CdUpdated), "99"); err != nil {
		t.Fatalf("Await = %v, want nil (no-op for CD events)", err)
	}
}
