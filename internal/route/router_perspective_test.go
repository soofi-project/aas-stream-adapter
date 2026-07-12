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

// beeElem builds a registration whose BasicEventElement idShort path is known,
// so change-mode routing can attach a `source` reference.
func beeElem(submodelID, observedPath, beePath, topic string) scanner.DiscoveredEventElement {
	return scanner.DiscoveredEventElement{
		SubmodelID:              submodelID,
		ObservedIDShortPath:     observedPath,
		EventElementIDShortPath: beePath,
		MessageTopic:            topic,
	}
}

func TestRoute_ChangeMode_SourceReferencesBEE(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(beeElem("urn:sm:1", "", "Events.Evt", "t"))}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent).SourceReference
	want := event.ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Events.Evt")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("SourceReference = %v, want %v", got, want)
	}
}

func TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSources(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		beeElem("urn:sm:1", "Prop_A", "Evt_1", "same/topic"),
		beeElem("urn:sm:1", "Prop_B", "Evt_2", "same/topic"),
	)}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 events (one per BEE identity)", out)
	}
	src1 := out[0].Event.(*event.SubmodelEvent).SourceReference
	src2 := out[1].Event.(*event.SubmodelEvent).SourceReference
	if reflect.DeepEqual(src1, src2) {
		t.Errorf("both events carry the same source %v, want distinct BEE references", src1)
	}
}

func TestRoute_ChangeMode_SameBEEDuplicateStillDedupes(t *testing.T) {
	// The same BEE matched via two registrations towards the same destination
	// collapses into one event.
	r := &BasicEventElementRouter{Index: indexWith(
		beeElem("urn:sm:1", "Prop_A", "Evt_1", "same/topic"),
		beeElem("urn:sm:1", "Prop_B", "Evt_1", "same/topic"),
	)}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 deduplicated event for the same BEE", out)
	}
}

func TestRoute_ChangeMode_NativeGranularityUntouched(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(beeElem("urn:sm:1", "SMC_1", "Evt", "t"))}
	// SME event below the observed path is delivered as-is (native granularity),
	// not translated to the observable's path.
	ev := smeEventWithPath("urn:sm:1", "SMC_1.Property_1")
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.Type != event.SmeUpdated || got.ElementIDShortPath != "SMC_1.Property_1" {
		t.Errorf("event = %v @ %q, want SmeUpdated @ SMC_1.Property_1 (native granularity)", got.Type, got.ElementIDShortPath)
	}
	if got.ObservableOverride != nil {
		t.Errorf("ObservableOverride = %v, want nil in change mode", got.ObservableOverride)
	}
}

func TestRoute_ChangeMode_MissingBEEPathOmitsSourceAndKeepsEvent(t *testing.T) {
	// mkElem leaves EventElementIDShortPath empty (Postgres-style discovery):
	// `source` is omitted and the original event is reused unmodified.
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t"))}
	ev := smEvent("urn:sm:1")
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is a copy, want the original event when no source is attached")
	}
	if src := out[0].Event.(*event.SubmodelEvent).SourceReference; src != nil {
		t.Errorf("SourceReference = %v, want nil for unknown BEE path", src)
	}
}

func TestRoute_ChangeMode_OriginalEventNotMutated(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(beeElem("urn:sm:1", "", "Evt", "t"))}
	ev := smEvent("urn:sm:1")
	if out := routeDests(t, r, ev); len(out) != 1 {
		t.Fatalf("want 1 routed event")
	}
	if ev.SourceReference != nil || ev.ObservableOverride != nil {
		t.Errorf("original event mutated: source=%v override=%v", ev.SourceReference, ev.ObservableOverride)
	}
}

func TestRoute_ObservableMode_SmDeletedFansOutToEveryObservable(t *testing.T) {
	r := &BasicEventElementRouter{
		Index: indexWith(
			beeElem("urn:sm:1", "Prop_A", "Evt_1", "topic/a"),
			beeElem("urn:sm:1", "SMC_1.P", "Evt_2", "topic/b"),
			beeElem("urn:sm:1", "", "Evt_3", "topic/c"),
		),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmDeleted, SubmodelID: "urn:sm:1", Timestamp: time.Now(),
	})
	if len(out) != 3 {
		t.Fatalf("Route = %v, want 3 deleted lifecycles (one per observable)", out)
	}
	wantByTopic := map[string]struct {
		typ  event.SubmodelEventType
		path string
	}{
		"topic/a": {event.SmeDeleted, "Prop_A"},
		"topic/b": {event.SmeDeleted, "SMC_1.P"},
		"topic/c": {event.SmDeleted, ""},
	}
	for _, ro := range out {
		want := wantByTopic[ro.Topic]
		got := ro.Event.(*event.SubmodelEvent)
		if got.Type != want.typ || got.ElementIDShortPath != want.path {
			t.Errorf("topic %s: event = %v @ %q, want %v @ %q", ro.Topic, got.Type, got.ElementIDShortPath, want.typ, want.path)
		}
	}
}

func TestRoute_ObservableMode_DedupesPerObservableAndDestination(t *testing.T) {
	// Two distinct BEEs observing the SAME observable towards the same
	// destination collapse into one event; the first in sort order supplies
	// `source`.
	r := &BasicEventElementRouter{
		Index: indexWith(
			beeElem("urn:sm:1", "Prop_A", "Evt_1", "same/topic"),
			beeElem("urn:sm:1", "Prop_A", "Evt_2", "same/topic"),
		),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 event per (observable, destination)", out)
	}
	got := out[0].Event.(*event.SubmodelEvent).SourceReference
	want := event.ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt_1")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("SourceReference = %v, want first registration in sort order (%v)", got, want)
	}
}

// Observable mode enriches the translated event with the registered
// observable's semantic ID; change mode leaves the field empty (#120).
func TestRoute_ObservableMode_CarriesObservableSemanticID(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	semID := "urn:sem:observable"
	reg.ObservedSemanticID = &semID
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.ObservableSemanticID != semID {
		t.Errorf("ObservableSemanticID = %q, want %q", got.ObservableSemanticID, semID)
	}
}

func TestRoute_ChangeMode_NoObservableSemanticID(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	semID := "urn:sem:observable"
	reg.ObservedSemanticID = &semID
	r := &BasicEventElementRouter{Index: indexWith(reg)}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.ObservableSemanticID != "" {
		t.Errorf("ObservableSemanticID = %q, want empty in change mode", got.ObservableSemanticID)
	}
}

// smWithSMC builds a submodel containing SMC_1 with a single property P.
func smWithSMC(smID, propVal string) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel(smID)
	p := buildProp("P")
	p.SetValue(&propVal)
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{buildSMC("SMC_1", p)})
	return sm
}

// TestRoute_ObservableMode_ParentUpdateViaSMEExpansion covers the Mongo
// top-level granularity: SME expansion emits an SmeUpdated at "SMC_1", and the
// registration observing "SMC_1.P" receives the translated observable
// lifecycle (matrix case 9: parent updated, observable present).
func TestRoute_ObservableMode_ParentUpdateViaSMEExpansion(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:       indexWith(beeElem("urn:sm:1", "SMC_1.P", "Evt", "t")),
		Perspective: PerspectiveObservable,
	}

	// Seed the diff cache.
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithSMC("urn:sm:1", "old"), Timestamp: time.Now(),
	})

	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: smWithSMC("urn:sm:1", "new"), Timestamp: time.Now(),
	})
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 translated event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.Type != event.SmeUpdated || got.ElementIDShortPath != "SMC_1.P" {
		t.Fatalf("event = %v @ %q, want SmeUpdated @ SMC_1.P (observable lifecycle)", got.Type, got.ElementIDShortPath)
	}
	// Payload: the observable extracted from the changed container's post-image.
	if got.Element == nil || got.Element.IDShort() == nil || *got.Element.IDShort() != "P" {
		t.Errorf("payload element = %v, want the extracted observable P", got.Element)
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "SMC_1.P")
	if !reflect.DeepEqual(got.ObservableOverride, want) {
		t.Errorf("ObservableOverride = %v, want %v", got.ObservableOverride, want)
	}
}

// TestRoute_ObservableMode_DeepChangePathExactMatch covers Postgres-style
// element-granular events: a native SmeUpdated at the observed path itself is
// an exact match (matrix case 2) and keeps the event's own payload.
func TestRoute_ObservableMode_DeepChangePathExactMatch(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:       indexWith(beeElem("urn:sm:1", "SMC_1.P", "Evt", "t")),
		Perspective: PerspectiveObservable,
	}
	p := buildProp("P")
	ev := &event.SubmodelEvent{
		Type:               event.SmeUpdated,
		SubmodelID:         "urn:sm:1",
		ElementIDShortPath: "SMC_1.P",
		Element:            p,
		Timestamp:          time.Now(),
	}
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 translated event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.Type != event.SmeUpdated || got.ElementIDShortPath != "SMC_1.P" {
		t.Errorf("event = %v @ %q, want SmeUpdated @ SMC_1.P", got.Type, got.ElementIDShortPath)
	}
	if got.Element != aastypes.ISubmodelElement(p) {
		t.Errorf("payload element = %v, want the event's own post-image", got.Element)
	}
	// The original event must not be mutated by the translation.
	if ev.SourceReference != nil || ev.ObservableOverride != nil {
		t.Errorf("original event mutated: source=%v override=%v", ev.SourceReference, ev.ObservableOverride)
	}
}

// TestRoute_SMEExpansion_RemovedElementEmitsSmeDeleted proves that a full-
// document update removing a top-level element surfaces the removal as an
// SmeDeleted alongside the other changes — a removed element must not be
// silently dropped by the expansion diff (observable-mode contract, #115).
func TestRoute_SMEExpansion_RemovedElementEmitsSmeDeleted(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "observer-a"),
		mkElem("urn:sm:1", "Prop_B", "observer-b"),
	)}

	// Seed the diff cache with both properties.
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithTwoProperties("urn:sm:1", "Prop_A", "old", "Prop_B", "old"),
	})

	// Prop_A is removed AND Prop_B changes in the same update.
	after := aastypes.NewSubmodel("urn:sm:1")
	b := buildProp("Prop_B")
	v := "new"
	b.SetValue(&v)
	after.SetSubmodelElements([]aastypes.ISubmodelElement{b})

	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmUpdated, Submodel: after, Timestamp: time.Now(),
	})
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2 events (SmeDeleted Prop_A + SmeUpdated Prop_B)", out)
	}
	byTopic := map[string]*event.SubmodelEvent{}
	for _, ro := range out {
		byTopic[ro.Topic] = ro.Event.(*event.SubmodelEvent)
	}
	if got := byTopic["observer-a"]; got == nil || got.Type != event.SmeDeleted || got.Element != nil {
		t.Errorf("observer-a event = %+v, want SmeDeleted without payload", got)
	}
	if got := byTopic["observer-b"]; got == nil || got.Type != event.SmeUpdated {
		t.Errorf("observer-b event = %+v, want SmeUpdated", got)
	}
}
