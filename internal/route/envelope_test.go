package route

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// Several registrations matching one change share the source's event and
// differ only in their envelopes.
func TestRoute_RegistrationsShareTheEventAndDifferInEnvelope(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		beeElem("urn:sm:1", "Prop_A", "Evt_1", "t1"),
		beeElem("urn:sm:1", "Prop_A", "Evt_2", "t2"),
	)}
	ev := smeEventWithPath("urn:sm:1", "Prop_A")
	out := routeDests(t, r, ev)
	if len(out) != 2 {
		t.Fatalf("Route = %v, want 2", out)
	}
	for i, re := range out {
		if re.Event != event.Event(ev) {
			t.Errorf("out[%d]: routed event is a copy, want the source's event", i)
		}
	}
	a, b := event.ObservableReferenceID(srcOf(t, out[0])), event.ObservableReferenceID(srcOf(t, out[1]))
	if a == b || a == "" || b == "" {
		t.Errorf("sources = %q / %q, want two distinct BEEs", a, b)
	}
}

// Change perspective leaves the observable override unset, so the mapper
// derives observableReference from the changed element.
func TestRoute_ChangeMode_EnvelopeHasNoObservable(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(beeElem("urn:sm:1", "Prop_A", "Evt", "t"))}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1", out)
	}
	if out[0].Envelope.Observable != nil || out[0].Envelope.ObservableSemanticID != nil {
		t.Errorf("envelope = %+v, want no observable override in change mode", out[0].Envelope)
	}
}

// A BEE key chain with a key type Part 1 does not define yields no `source`
// (logged) rather than a malformed one; the event is still delivered.
func TestRoute_InvalidBEEReferenceOmitsSource(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.EventElementKeys = []aasref.Key{{Type: "Gadget", Value: "Evt"}}
	reg.SemanticID = semRefMap("urn:sem:x")
	r := &BasicEventElementRouter{Index: indexWith(reg)}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want the event delivered", out)
	}
	if out[0].Envelope.Source != nil || out[0].Envelope.SourceSemanticID != nil {
		t.Errorf("envelope = %+v, want source and sourceSemanticId omitted", out[0].Envelope)
	}
}

// In observable perspective, a registration whose observed keys are not a
// valid Reference is skipped instead of emitting a wrong observable.
func TestRoute_ObservableMode_InvalidObservedReferenceSkipsRegistration(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.ObservedKeys = []aasref.Key{{Type: "Submodel", Value: "urn:sm:1"}, {Type: "Gadget", Value: "Prop_A"}}
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}
	if out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A")); len(out) != 0 {
		t.Errorf("Route = %v, want the registration skipped", out)
	}
}

// An observed referredSemanticId that is not a valid Reference is optional
// and only omitted: the registration still delivers, with the observable
// reference intact.
func TestRoute_ObservableMode_InvalidObservedSemanticIDIsOmitted(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.ObservedSemanticID = map[string]any{"type": "ExternalReference", "keys": "not-a-list"}
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}
	ev := smeEventWithPath("urn:sm:1", "Prop_A")
	ev.Element = nil
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want the event delivered", out)
	}
	if out[0].Envelope.Observable == nil {
		t.Error("Envelope.Observable is nil, want the registered observable")
	}
	if out[0].Envelope.ObservableSemanticID != nil {
		t.Errorf("ObservableSemanticID = %v, want omitted", out[0].Envelope.ObservableSemanticID)
	}
}
