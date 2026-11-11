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
	r := &BasicEventElementRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}
	out := routeDests(t, r, aasEv("urn:aas:1", event.AasUpdated))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Topic != "aas/topic" {
		t.Errorf("Topic = %q, want aas/topic", out[0].Topic)
	}
	got := out[0].Event.(*event.AasEvent)
	want := event.ModelReference("Submodel", "urn:sm:A", "SubmodelElement", "Events", "BasicEventElement", "Evt")
	if !reflect.DeepEqual(got.SourceReference, want) {
		t.Errorf("SourceReference = %v, want %v (the BEE lives in submodel A)", got.SourceReference, want)
	}
}

func TestRoute_ChangeMode_AasEvent_NoMatchForWrongAasID(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}
	if out := routeDests(t, r, aasEv("urn:aas:other", event.AasUpdated)); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
	// A submodel event carrying the AAS id as its submodel id must not match
	// either — the AAS-id keyspace is separate from the submodel-id keyspace.
	if out := routeDests(t, r, smEvent("urn:aas:1")); len(out) != 0 {
		t.Errorf("Route(submodel urn:aas:1) = %v, want drop (empty)", out)
	}
}

func TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSourcesAAS(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		aasBeeElem("urn:sm:A", "urn:aas:1", "Evt_1", "same/topic"),
		aasBeeElem("urn:sm:B", "urn:aas:1", "Evt_2", "same/topic"),
	)}
	out := routeDests(t, r, aasEv("urn:aas:1", event.SmRefAdded))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 events (one per BEE identity)", out)
	}
	src1 := out[0].Event.(*event.AasEvent).SourceReference
	src2 := out[1].Event.(*event.AasEvent).SourceReference
	if reflect.DeepEqual(src1, src2) {
		t.Errorf("both events carry the same source %v, want distinct BEE references", src1)
	}
}

func TestRoute_ChangeMode_DuplicateRegistrationCollapsesAAS(t *testing.T) {
	// The same BEE matched via two registrations towards the same destination
	// collapses into one event (same dedup semantics as submodel events).
	r := &BasicEventElementRouter{Index: indexWith(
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
	r := &BasicEventElementRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}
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
	if ev.SourceReference != nil {
		t.Errorf("original event mutated: source=%v", ev.SourceReference)
	}
}

// TestRoute_PerspectiveObservable_DropsAasEvent is the explicit scope-boundary
// regression for this path: the observable perspective has no AAS-level
// lifecycle translation, so AAS events must keep dropping (and not panic).
func TestRoute_PerspectiveObservable_DropsAasEvent(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:       indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic")),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, aasEv("urn:aas:1", event.AasUpdated))
	if len(out) != 0 {
		t.Errorf("Route = %v, want drop under observable perspective (no AAS lifecycle translation yet)", out)
	}
}

func TestRoute_ChangeMode_AasEvent_NilAAS(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic"))}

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

// Await must be a no-op for AAS events even with a Barrier configured: the
// barrier only gates SmCreated/SmUpdated, and an AAS event must neither block
// nor error on it.
func TestAwait_AasEvent_NoOp(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:   indexWith(aasBeeElem("urn:sm:A", "urn:aas:1", "Events.Evt", "aas/topic")),
		Barrier: NewWatermark(numericCompare),
	}
	if err := r.Await(context.Background(), aasEv("urn:aas:1", event.AasUpdated), "99"); err != nil {
		t.Fatalf("Await = %v, want nil (no-op for AAS events)", err)
	}
}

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

// An AAS event is filtered by the kind it carries on the wire, not the kind it
// sorts by: a removed submodel reference sorts as a delete but is an update of
// the shell, so a BEE restricted to updates receives it and one restricted to
// deletes does not.
func TestRoute_AasEvent_ChangeTypeRestrictionUsesWireKind(t *testing.T) {
	onUpdate := aasBeeElem("urn:sm:A", "urn:aas:1", "OnUpdate", "aas/topic")
	onUpdate.SemanticID = semRefMap(DiscussionPaperEventUpdate)
	onDelete := aasBeeElem("urn:sm:A", "urn:aas:1", "OnDelete", "aas/topic")
	onDelete.SemanticID = semRefMap(DiscussionPaperEventDelete)
	r := &BasicEventElementRouter{Index: indexWith(onUpdate, onDelete)}

	out := routeDests(t, r, aasEv("urn:aas:1", event.SmRefDeleted))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want exactly the update-restricted BEE", out)
	}
	got := event.ObservableReferenceID(out[0].Event.(*event.AasEvent).SourceReference)
	if got != "urn:sm:A/OnUpdate" {
		t.Errorf("routed to %s, want urn:sm:A/OnUpdate", got)
	}
}
