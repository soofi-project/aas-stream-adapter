package route

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// refMap renders an envelope reference in its wire form, so assertions can
// compare against event.ModelReference / semRefMap maps. Nil stays nil.
func refMap(ref aastypes.IReference) map[string]any {
	return aasref.ReferenceJSON(ref)
}

// srcOf is the routed event's `source` in wire form.
func srcOf(t *testing.T, re mirror.RoutedEvent) map[string]any {
	t.Helper()
	return refMap(re.Envelope.Source)
}

// translated is a translateObservable result in the shape the perspective
// tests assert on: the synthesized event plus the observable override in
// wire form.
type translated struct {
	*event.SubmodelEvent
	ObservableOverride   map[string]any
	ObservableSemanticID map[string]any
}

// translateT runs translateObservable and fails the test on an error. Nil
// when the translation yields no event.
func translateT(t *testing.T, sme *event.SubmodelEvent, submodelID, changePath string, reg scanner.DiscoveredEventElement, cache *ObservedCache) *translated {
	t.Helper()
	ev, obs, err := translateObservable(sme, submodelID, changePath, reg, cache)
	if err != nil {
		t.Fatalf("translateObservable: %v", err)
	}
	if ev == nil {
		return nil
	}
	return &translated{SubmodelEvent: ev, ObservableOverride: refMap(obs.ref), ObservableSemanticID: refMap(obs.semanticID)}
}

func sourceRefMap(t *testing.T, reg scanner.DiscoveredEventElement) map[string]any {
	t.Helper()
	ref, err := sourceReference(reg)
	if err != nil {
		t.Fatalf("sourceReference: %v", err)
	}
	return refMap(ref)
}

func observableRefMap(t *testing.T, reg scanner.DiscoveredEventElement) map[string]any {
	t.Helper()
	ref, err := observableReference(reg)
	if err != nil {
		t.Fatalf("observableReference: %v", err)
	}
	return refMap(ref)
}
