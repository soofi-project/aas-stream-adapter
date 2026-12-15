package route

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// These tests pin the dispatcher on its own, independent of how a router
// looked the registrations up.

func newTestDispatcher() *dispatcher {
	return &dispatcher{vocab: newChangeTypeVocabulary(event.ChangeTypeSemantics{})}
}

// survivors is the set of (submodel, BEE path, topic) that produced an
// event, recovered from each event's source reference.
func survivors(t *testing.T, evs []routedEvent) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	for _, e := range evs {
		keys := aasref.ReferenceKeys(refMap(e.Envelope.Source))
		if len(keys) < 2 {
			t.Fatalf("event on %s has no source", e.Topic)
		}
		out[keys[0].Value+"|"+keys[len(keys)-1].Value+"|"+e.Topic] = true
	}
	return out
}

func bufLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

// bee is a registration of the BasicEventElement at beePath in submodel
// smID, observing smID's element observedPath, delivering to topic.
func bee(smID, beePath, observedPath, topic string) scanner.DiscoveredEventElement {
	r := mkElem(smID, observedPath, topic)
	r.EventElementIDShortPath = beePath
	return r
}

func dispatchedTopics(evs []routedEvent) []string {
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = e.Topic
	}
	return out
}

var updatedEvent = &event.SubmodelEvent{Type: event.SmUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_A"}

// Duplicate registrations of one BEE towards one destination collapse,
// distinct BEEs towards the same destination each produce an event, and a
// BEE's identity includes its submodel (template reuse).
func TestDispatcher_ChangeDedupByBEEAndDestination(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	regs := []scanner.DiscoveredEventElement{
		bee("urn:sm:1", "Evt_1", "Prop_A", "t"),
		bee("urn:sm:1", "Evt_1", "Prop_A", "t"), // duplicate
		bee("urn:sm:1", "Evt_2", "Prop_A", "t"), // other BEE, same topic
		bee("urn:sm:2", "Evt_1", "Prop_A", "t"), // same path in another submodel
		bee("urn:sm:1", "Evt_1", "Prop_A", "u"), // same BEE, other topic
	}
	out := d.change(context.Background(), updatedEvent, "urn:sm:1", regs, log, kindUpdated, kindUpdated, "Prop_A")
	if len(out) != 4 {
		t.Fatalf("got %d events %v, want 4", len(out), dispatchedTopics(out))
	}
	got := survivors(t, out)
	for _, want := range []string{"urn:sm:1|Evt_1|t", "urn:sm:1|Evt_2|t", "urn:sm:2|Evt_1|t", "urn:sm:1|Evt_1|u"} {
		if !got[want] {
			t.Errorf("missing %s, got %v", want, got)
		}
	}
	for _, e := range out {
		if e.Event != updatedEvent {
			t.Error("an outgoing event is not the shared input event")
		}
	}
}

// Only BEEs admitting the wire kind take part, and a restricted BEE cannot
// claim the dedup identity of an unrestricted duplicate.
func TestDispatcher_ChangeFiltersBeforeDedup(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	createOnly := bee("urn:sm:1", "Evt", "Prop_A", "t")
	createOnly.SemanticID = semRefMap(event.IRIChangeTypeCreated)
	plain := bee("urn:sm:1", "Evt", "Prop_A", "t")

	// The two registrations tie on every sort key, so both input orders are
	// tried: the restricted one must not win the identity in either.
	for _, regs := range [][]scanner.DiscoveredEventElement{{createOnly, plain}, {plain, createOnly}} {
		out := d.change(context.Background(), updatedEvent, "urn:sm:1", regs, log, kindUpdated, kindUpdated, "Prop_A")
		if len(out) != 1 {
			t.Fatalf("got %d events, want 1 (the unrestricted registration)", len(out))
		}
		if out[0].Envelope.SourceSemanticID != nil {
			t.Errorf("sourceSemanticId = %v, want the unrestricted registration's (none)", out[0].Envelope.SourceSemanticID)
		}
	}

	if none := d.change(context.Background(), updatedEvent, "urn:sm:1",
		[]scanner.DiscoveredEventElement{createOnly}, log, kindUpdated, kindUpdated, "Prop_A"); len(none) != 0 {
		t.Fatalf("a create-only BEE received an update: %v", dispatchedTopics(none))
	}
}

// The filter uses the wire kind, the ordering the sort kind: an AAS
// submodel-reference removal sorts as a delete but goes out as an update.
func TestDispatcher_ChangeFiltersOnWireKindAndOrdersBySortKind(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	updateOnly := bee("urn:sm:1", "Evt", "", "t")
	updateOnly.SemanticID = semRefMap(event.IRIChangeTypeUpdated)
	out := d.change(context.Background(), &event.AasEvent{Type: event.SmRefDeleted}, "urn:aas:1",
		[]scanner.DiscoveredEventElement{updateOnly}, log, kindDeleted, kindUpdated, "")
	if len(out) != 1 {
		t.Fatalf("got %d events, want 1: the wire kind is updated", len(out))
	}
	if out[0].kind != kindDeleted {
		t.Errorf("ordering kind = %v, want deleted", out[0].kind)
	}
}

// Each event carries its registration's source; an unknown BEE path omits it.
func TestDispatcher_ChangeEnvelopePerRegistration(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	known := bee("urn:sm:1", "Evt", "Prop_A", "t")
	unknown := bee("urn:sm:1", "", "Prop_A", "u")
	out := d.change(context.Background(), updatedEvent, "urn:sm:1",
		[]scanner.DiscoveredEventElement{known, unknown}, log, kindUpdated, kindUpdated, "Prop_A")
	if len(out) != 2 {
		t.Fatalf("got %d events, want 2", len(out))
	}
	for _, e := range out {
		switch e.Topic {
		case "t":
			if e.Envelope.Source == nil {
				t.Error("known BEE: source missing")
			}
		case "u":
			if e.Envelope.Source != nil {
				t.Error("unknown BEE path: source set, want omitted")
			}
		}
	}
}

// An unmapped messageBroker is reported once per reference, and the event
// still goes out, addressed with the broker reference.
func TestDispatcher_WarnsUnmappedBrokerOnce(t *testing.T) {
	d := newTestDispatcher()
	log, buf := bufLogger()
	reg := bee("urn:sm:1", "Evt", "Prop_A", "t")
	reg.MessageBroker = "broker-ref"
	for i := 0; i < 3; i++ {
		out := d.change(context.Background(), updatedEvent, "urn:sm:1", []scanner.DiscoveredEventElement{reg}, log, kindUpdated, kindUpdated, "Prop_A")
		if len(out) != 1 || out[0].BrokerRef != "broker-ref" {
			t.Fatalf("call %d: got %+v, want one event with the broker reference", i, out)
		}
	}
	if n := strings.Count(buf.String(), "messageBroker reference not mapped"); n != 1 {
		t.Errorf("warned %d times, want once:\n%s", n, buf.String())
	}
}

// A broker a configured sink is mapped to is not reported; the event still
// carries the broker key, which selects the sink downstream.
func TestDispatcher_KnownBrokerIsNotReported(t *testing.T) {
	d := newTestDispatcher()
	key := aasref.ReferenceKey("urn:broker:kafka")
	d.knownBroker = func(b string) bool { return b == key }
	log, buf := bufLogger()
	reg := bee("urn:sm:1", "Evt", "Prop_A", "t")
	reg.MessageBroker = key
	out := d.change(context.Background(), updatedEvent, "urn:sm:1", []scanner.DiscoveredEventElement{reg}, log, kindUpdated, kindUpdated, "Prop_A")
	if len(out) != 1 || out[0].BrokerRef != key {
		t.Fatalf("got %+v, want one event with broker key %q", out, key)
	}
	if strings.Contains(buf.String(), "messageBroker reference not mapped") {
		t.Errorf("known broker reported as unmapped:\n%s", buf.String())
	}
}

// An unknown broker is reported once with a readable reference, not the raw
// key, even when other brokers are known.
func TestDispatcher_UnknownBrokerReportedReadably(t *testing.T) {
	d := newTestDispatcher()
	d.knownBroker = func(b string) bool { return b == aasref.ReferenceKey("urn:broker:kafka") }
	log, buf := bufLogger()
	reg := bee("urn:sm:1", "Evt", "Prop_A", "t")
	reg.MessageBroker = aasref.ReferenceKey(aasref.ModelReference([]aasref.Key{
		{Type: "Submodel", Value: "https://x/sm/infra"},
		{Type: "SubmodelElementCollection", Value: "Nats"},
	}))
	for i := 0; i < 2; i++ {
		d.change(context.Background(), updatedEvent, "urn:sm:1", []scanner.DiscoveredEventElement{reg}, log, kindUpdated, kindUpdated, "Prop_A")
	}
	if n := strings.Count(buf.String(), "messageBroker reference not mapped"); n != 1 {
		t.Errorf("warned %d times, want once:\n%s", n, buf.String())
	}
	if !strings.Contains(buf.String(), "ModelReference(Submodel=https://x/sm/infra, SubmodelElementCollection=Nats)") {
		t.Errorf("warning lacks the readable reference:\n%s", buf.String())
	}
}

// An invalid semanticId is reported once per registration and omitted.
func TestDispatcher_WarnsInvalidRegistrationOnce(t *testing.T) {
	d := newTestDispatcher()
	log, buf := bufLogger()
	reg := bee("urn:sm:1", "Evt", "Prop_A", "t")
	reg.SemanticID = map[string]any{"type": "NoSuchType"}
	for i := 0; i < 3; i++ {
		out := d.change(context.Background(), updatedEvent, "urn:sm:1", []scanner.DiscoveredEventElement{reg}, log, kindUpdated, kindUpdated, "Prop_A")
		if len(out) != 1 || out[0].Envelope.SourceSemanticID != nil {
			t.Fatalf("call %d: got %+v, want one event without sourceSemanticId", i, out)
		}
	}
	if n := strings.Count(buf.String(), "semanticId is not a valid Reference"); n != 1 {
		t.Errorf("warned %d times, want once:\n%s", n, buf.String())
	}
}

// A BEE that was valid when first checked and is edited to an invalid
// semanticId later is reported. Repeated events with unchanged content warn
// once; every change of content is checked again.
func TestDispatcher_WarnsAgainWhenRegistrationChanges(t *testing.T) {
	d := newTestDispatcher()
	log, buf := bufLogger()
	route := func(reg scanner.DiscoveredEventElement) {
		d.change(context.Background(), updatedEvent, "urn:sm:1", []scanner.DiscoveredEventElement{reg}, log, kindUpdated, kindUpdated, "Prop_A")
	}
	valid := bee("urn:sm:1", "Evt", "Prop_A", "t")
	route(valid)
	route(valid)

	edited := valid
	edited.SemanticID = map[string]any{"type": "NoSuchType"}
	route(edited)
	route(edited)
	if n := strings.Count(buf.String(), "semanticId is not a valid Reference"); n != 1 {
		t.Fatalf("after the edit: warned %d times, want once:\n%s", n, buf.String())
	}

	editedAgain := valid
	editedAgain.SemanticID = map[string]any{"type": "OtherNoSuchType"}
	route(editedAgain)
	route(editedAgain)
	if n := strings.Count(buf.String(), "semanticId is not a valid Reference"); n != 2 {
		t.Errorf("after the second edit: warned %d times, want twice:\n%s", n, buf.String())
	}
}

// Two BEEs of unknown path share one identity. In the observable perspective
// each still translates the change into its own observable's lifecycle, so
// BEEs observing different elements are not collapsed: a child change gives
// the container's observer an update and the child's observer its own event.
func TestDispatcher_ObservableKeepsUnknownPathBEEsOnDifferentObservables(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	onContainer, onChild := regObserving("SMC"), regObserving("SMC.P")
	onContainer.EventElementIDShortPath, onChild.EventElementIDShortPath = "", ""
	sme := smeChange(event.SmeUpdated, "SMC.P", buildProp("P"))
	out := d.observable(context.Background(), sme, "urn:sm:1", "SMC.P",
		[]scanner.DiscoveredEventElement{onContainer, onChild}, log)
	var observed []string
	for _, e := range finishRouted(out) {
		keys := aasref.ReferenceKeys(refMap(e.Envelope.Observable))
		observed = append(observed, keys[len(keys)-1].Value)
	}
	if want := []string{"SMC", "P"}; !reflect.DeepEqual(observed, want) {
		t.Errorf("observables = %v, want %v", observed, want)
	}
}

// Submodels sharing a template (the same BEE path) that observe one foreign
// element towards one topic each get their own event, in a fixed order
// whatever order the index returns them in: `source` never swaps between
// them. Both perspectives.
func TestDispatcher_TemplateSharingBEEsKeepTheirOwnEventInFixedOrder(t *testing.T) {
	inSubmodel := func(container string) scanner.DiscoveredEventElement {
		reg := regObserving("P")
		reg.SubmodelID = container
		reg.ObservedTargetID = "urn:sm:obs"
		return reg
	}
	a, c := inSubmodel("urn:sm:A"), inSubmodel("urn:sm:C")
	sme := smeChange(event.SmeUpdated, "P", buildProp("P"))
	sme.SubmodelID = "urn:sm:obs"
	sourcesOf := func(evs []routedEvent) []string {
		var got []string
		for _, e := range finishRouted(evs) {
			got = append(got, aasref.ReferenceKeys(refMap(e.Envelope.Source))[0].Value)
		}
		return got
	}
	want := []string{"urn:sm:A", "urn:sm:C"}
	for _, order := range [][]scanner.DiscoveredEventElement{{a, c}, {c, a}} {
		log, _ := bufLogger()
		d := newTestDispatcher()
		obs := d.observable(context.Background(), sme, "urn:sm:obs", "P", slices.Clone(order), log)
		if got := sourcesOf(obs); !reflect.DeepEqual(got, want) {
			t.Errorf("observable, input %s first: sources = %v, want %v", order[0].SubmodelID, got, want)
		}
		chg := d.change(context.Background(), sme, "urn:sm:obs", slices.Clone(order), log, kindUpdated, kindUpdated, "P")
		if got := sourcesOf(chg); !reflect.DeepEqual(got, want) {
			t.Errorf("change, input %s first: sources = %v, want %v", order[0].SubmodelID, got, want)
		}
	}
}

// The observable perspective skips registrations it cannot translate and
// emits one event per BEE and destination, collapsing only duplicates of one
// BEE.
func TestDispatcher_ObservableSkipsUnroutableAndDedupsPerBEE(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	a := regObserving("P")
	b := regObserving("P")
	b.EventElementIDShortPath = "Evt_other" // same observable, same topic
	aasKind := regObserving("")
	aasKind.ObservedKind = "AssetAdministrationShell"
	aasKind.MessageTopic = "aas"

	// Two BEEs on the same observable and topic: each emits its own event,
	// with itself as `source`. A duplicate registration of one BEE collapses.
	// The AAS-kind registration is skipped.
	sme := smeChange(event.SmeUpdated, "P", buildProp("P"))
	out := d.observable(context.Background(), sme, "urn:sm:1", "P",
		[]scanner.DiscoveredEventElement{b, aasKind, a, a}, log)
	if len(out) != 2 || out[0].Topic != "t" || out[1].Topic != "t" {
		t.Fatalf("got %v, want two events on t", dispatchedTopics(out))
	}
	for _, e := range out {
		if e.Envelope.Observable == nil {
			t.Error("observable envelope missing")
		}
	}
	if got := survivors(t, out); !got["urn:sm:1|Evt|t"] || !got["urn:sm:1|Evt_other|t"] {
		t.Errorf("sources = %v, want Evt and Evt_other", got)
	}
}

// The observable perspective filters on the translated lifecycle: deleting a
// child is an update of the observed container, so an update-only BEE on the
// container receives it and a delete-only one does not.
func TestDispatcher_ObservableFiltersOnTranslatedKind(t *testing.T) {
	d := newTestDispatcher()
	log, _ := bufLogger()
	updateOnly := regObserving("SMC")
	updateOnly.SemanticID = semRefMap(event.IRIChangeTypeUpdated)
	updateOnly.MessageTopic = "upd"
	deleteOnly := regObserving("SMC")
	deleteOnly.SemanticID = semRefMap(event.IRIChangeTypeDeleted)
	deleteOnly.MessageTopic = "del"

	sme := smeChange(event.SmeDeleted, "SMC.P", nil)
	out := d.observable(context.Background(), sme, "urn:sm:1", "SMC.P",
		[]scanner.DiscoveredEventElement{updateOnly, deleteOnly}, log)
	if len(out) != 1 || out[0].Topic != "upd" {
		t.Fatalf("got %v, want only the update-only BEE", dispatchedTopics(out))
	}
}

// The router wires its exported configuration into the dispatcher.
func TestRouterSetupWiresDispatcher(t *testing.T) {
	r := &BasicEventElementRouter{
		Perspective: PerspectiveObservable,
		ChangeTypes: event.ChangeTypeSemantics{Created: "urn:ct:c", Updated: "urn:ct:u", Deleted: "urn:ct:d"},
	}
	r.setup()
	if r.disp.vocab["urn:ct:u"] != kindUpdated || r.disp.vocab[event.IRIChangeTypeCreated] != kindCreated {
		t.Errorf("vocabulary = %v, want the configured and the Discussion Paper IRIs", r.disp.vocab)
	}
	if r.log == nil {
		t.Error("no logger set up")
	}
}
