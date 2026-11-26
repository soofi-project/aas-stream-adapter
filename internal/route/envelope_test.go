package route

import (
	"bytes"
	"log/slog"
	"reflect"
	"strings"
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

// A BEE key chain with a key type Part 1 does not define falls back to the
// key chain derived from the BEE's idShort path, as an empty chain does; the
// valid semanticId still travels.
func TestRoute_InvalidBEEKeyChainFallsBackToPath(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.EventElementKeys = []aasref.Key{{Type: "Gadget", Value: "Evt"}}
	reg.SemanticID = semRefMap("urn:sem:x")
	r := &BasicEventElementRouter{Index: indexWith(reg)}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want the event delivered", out)
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt")
	if got := srcOf(t, out[0]); !reflect.DeepEqual(got, want) {
		t.Errorf("source = %v, want the path-derived %v", got, want)
	}
	if got := refMap(out[0].Envelope.SourceSemanticID); !reflect.DeepEqual(got, semRefMap("urn:sem:x")) {
		t.Errorf("sourceSemanticId = %v, want the BEE's", got)
	}
}

// With neither a valid chain nor a path there is no `source`, and so no
// sourceSemanticId; the event is still delivered.
func TestRoute_InvalidBEEKeyChainWithoutPathOmitsSource(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "", "t")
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

// A valid `source` keeps travelling when only the BEE's semanticId is not a
// valid Reference; sourceSemanticId alone is omitted.
func TestRoute_InvalidBEESemanticIDOmitsOnlyIt(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.SemanticID = map[string]any{"type": "ExternalReference", "keys": "not-a-list"}
	r := &BasicEventElementRouter{Index: indexWith(reg)}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want the event delivered", out)
	}
	if out[0].Envelope.Source == nil {
		t.Error("source is nil, want the BEE")
	}
	if out[0].Envelope.SourceSemanticID != nil {
		t.Errorf("sourceSemanticId = %v, want omitted", out[0].Envelope.SourceSemanticID)
	}
}

// In observable perspective, observed keys that are not a valid Reference
// fall back to the observable derived from the observed path instead of
// dropping the registration.
func TestRoute_ObservableMode_InvalidObservedReferenceFallsBackToPath(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.ObservedKeys = []aasref.Key{{Type: "Submodel", Value: "urn:sm:1"}, {Type: "Gadget", Value: "Prop_A"}}
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want the event delivered", out)
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "Prop_A")
	if got := refMap(out[0].Envelope.Observable); !reflect.DeepEqual(got, want) {
		t.Errorf("observable = %v, want the path-derived %v", got, want)
	}
}

// An invalid registration is reported once, not on every matching event.
func TestRoute_InvalidRegistrationWarnsOnce(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.SemanticID = map[string]any{"type": "ExternalReference", "keys": "not-a-list"}
	var buf bytes.Buffer
	r := &BasicEventElementRouter{Index: indexWith(reg), Log: slog.New(slog.NewTextHandler(&buf, nil))}
	for i := 0; i < 3; i++ {
		routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	}
	if n := strings.Count(buf.String(), "semanticId is not a valid Reference"); n != 1 {
		t.Errorf("warned %d times, want once:\n%s", n, buf.String())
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
