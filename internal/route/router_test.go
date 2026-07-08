package route

import (
	"context"
	"log/slog"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// smEvent builds an SM-level event whose submodel id comes from the Submodel
// document (the mongo mapping never populates SubmodelID for SM events).
func smEvent(submodelID string) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:      event.SmUpdated,
		Submodel:  aastypes.NewSubmodel(submodelID),
		Timestamp: time.Now(),
	}
}

// smeEvent builds an SME-level event carrying the parent submodel id in the
// SubmodelID field.
func smeEvent(submodelID string) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:               event.SmeDeleted,
		SubmodelID:         submodelID,
		ElementIDShortPath: "Prop_A",
		Timestamp:          time.Now(),
	}
}

func indexWith(elems ...scanner.DiscoveredEventElement) *Index {
	ix := NewIndex()
	ix.ReplaceAll(elems)
	return ix
}

func routeDests(t *testing.T, r *BasicEventElementRouter, ev event.Event) []mirror.RoutedEvent {
	t.Helper()
	out, err := r.Route(context.Background(), ev)
	if err != nil {
		t.Fatalf("Route error: %v", err)
	}
	return out
}

func TestRouteMatchCarriesTopicAndBrokerRef(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(scanner.DiscoveredEventElement{
		SubmodelID:    "urn:sm:1",
		MessageTopic:  "bee/topic",
		MessageBroker: "urn:broker:1",
	})}

	ev := smEvent("urn:sm:1")
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is not the observed event")
	}
	if out[0].Topic != "bee/topic" || out[0].BrokerRef != "urn:broker:1" {
		t.Errorf("destination = %q/%q, want bee/topic/urn:broker:1", out[0].Topic, out[0].BrokerRef)
	}
}

func TestRouteNoRegistrationDrops(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:other", "", "t1"))}
	if out := routeDests(t, r, smEvent("urn:sm:1")); len(out) != 0 {
		t.Errorf("Route = %v, want drop (empty)", out)
	}
}

func TestRouteDropsNonSubmodelEvents(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	if out := routeDests(t, r, &event.AasEvent{Timestamp: time.Now()}); len(out) != 0 {
		t.Errorf("AasEvent routed to %v, want drop", out)
	}
	if out := routeDests(t, r, &event.ConceptDescriptionEvent{Timestamp: time.Now()}); len(out) != 0 {
		t.Errorf("ConceptDescriptionEvent routed to %v, want drop", out)
	}
}

func TestRouteDedupesIdenticalDestinations(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "same/topic"),
		mkElem("urn:sm:1", "Prop_B", "same/topic"),
	)}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 deduplicated routed event", out)
	}
	if out[0].Topic != "same/topic" {
		t.Errorf("Topic = %q, want same/topic", out[0].Topic)
	}
}

func TestRouteMultipleDestinationsDeterministicOrder(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "topic/b"),
		mkElem("urn:sm:1", "Prop_B", "topic/a"),
	)}
	// LookupSubmodel iterates a map, so run repeatedly to catch order flaps.
	for i := 0; i < 10; i++ {
		out := routeDests(t, r, smEvent("urn:sm:1"))
		if len(out) != 2 || out[0].Topic != "topic/a" || out[1].Topic != "topic/b" {
			t.Fatalf("Route topics = %v, want deterministic [topic/a topic/b]", out)
		}
	}
}

func TestRouteEmptyMessageTopicKeepsSinkDefault(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", ""))}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 || out[0].Topic != "" {
		t.Fatalf("Route = %v, want 1 event with empty topic (sink default)", out)
	}
}

func TestRouteResolvesSubmodelIDFromEventField(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	out := routeDests(t, r, smeEvent("urn:sm:1"))
	if len(out) != 1 || out[0].Topic != "t1" {
		t.Fatalf("SME event Route = %v, want 1 event with topic t1", out)
	}
}

func TestRouteDropsEventWithoutSubmodelID(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	ev := &event.SubmodelEvent{Type: event.SmUpdated, Timestamp: time.Now()}
	if out := routeDests(t, r, ev); len(out) != 0 {
		t.Errorf("Route = %v, want drop for event without submodel id", out)
	}
}

// countingHandler counts emitted warn records.
type countingHandler struct {
	slog.Handler
	warns *int
}

func (h countingHandler) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Level == slog.LevelWarn {
		*h.warns++
	}
	return nil
}

func TestRouteWarnsOncePerUnmappedBrokerAndPublishesToDefault(t *testing.T) {
	warns := 0
	r := &BasicEventElementRouter{
		Index: indexWith(scanner.DiscoveredEventElement{
			SubmodelID:    "urn:sm:1",
			MessageBroker: "urn:broker:unmapped",
		}),
		Log: slog.New(countingHandler{Handler: slog.Default().Handler(), warns: &warns}),
	}
	// Route twice: the unmapped-broker warning is gated to once per reference,
	// and the event is still routed (published to the default sink), not dropped.
	routeDests(t, r, smEvent("urn:sm:1"))
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 || out[0].BrokerRef != "urn:broker:unmapped" {
		t.Fatalf("Route = %v, want 1 event with BrokerRef urn:broker:unmapped", out)
	}
	if warns != 1 {
		t.Errorf("emitted %d warnings across two routes, want 1 (gated per reference)", warns)
	}
}

func TestRouteNilEventDropsWithoutPanic(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t1"))}
	if out := routeDests(t, r, nil); len(out) != 0 {
		t.Errorf("Route(nil) = %v, want drop", out)
	}
	if out := routeDests(t, r, (*event.SubmodelEvent)(nil)); len(out) != 0 {
		t.Errorf("Route(typed-nil) = %v, want drop", out)
	}
}
