package route

import (
	"context"
	"reflect"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// beeElem builds a registration whose BasicEventElement idShort path is known,
// so change-mode routing can attach a `source` reference. ObservedKind is
// derived from observedPath ("Submodel" when empty, "SubmodelElement"
// otherwise), matching what aasref.ExtractObservedTarget/observedTarget
// resolve for a genuine intra-submodel observation. ObservedTargetID defaults
// to submodelID (intra-submodel observation); see mkElem (index_test.go).
func beeElem(submodelID, observedPath, beePath, topic string) scanner.DiscoveredEventElement {
	kind := "SubmodelElement"
	if observedPath == "" {
		kind = "Submodel"
	}
	return scanner.DiscoveredEventElement{
		SubmodelID:              submodelID,
		ObservedTargetID:        submodelID,
		ObservedIDShortPath:     observedPath,
		ObservedKind:            kind,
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
	got := srcOf(t, out[0])
	want := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "Events", "BasicEventElement", "Evt")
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
	src1 := srcOf(t, out[0])
	src2 := srcOf(t, out[1])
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
	if refMap(out[0].Envelope.Observable) != nil {
		t.Errorf("ObservableOverride = %v, want nil in change mode", refMap(out[0].Envelope.Observable))
	}
}

func TestRoute_ChangeMode_MissingBEEPathOmitsSourceAndKeepsEvent(t *testing.T) {
	// mkElem leaves the BEE's own path and key chain empty, as a backend that
	// cannot reconstruct them would: `source` is omitted and the original event
	// is reused unmodified.
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "t"))}
	ev := smEvent("urn:sm:1")
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is a copy, want the original event when no source is attached")
	}
	if src := srcOf(t, out[0]); src != nil {
		t.Errorf("SourceReference = %v, want nil for unknown BEE path", src)
	}
}

func TestRoute_ChangeMode_OriginalEventNotMutated(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(beeElem("urn:sm:1", "", "Evt", "t"))}
	ev := smEvent("urn:sm:1")
	before := *ev
	out := routeDests(t, r, ev)
	if len(out) != 1 {
		t.Fatalf("want 1 routed event")
	}
	// The source travels in the envelope; the event is handed on as the
	// source produced it.
	if out[0].Event != event.Event(ev) {
		t.Errorf("routed event is a copy, want the source's event shared")
	}
	if !reflect.DeepEqual(*ev, before) {
		t.Errorf("original event mutated: %+v, was %+v", *ev, before)
	}
	if out[0].Envelope.Source == nil {
		t.Errorf("Envelope.Source is nil, want the BEE")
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

func TestRoute_ObservableMode_OneEventPerBEEAndDestination(t *testing.T) {
	// Two distinct BEEs observing the SAME observable towards the same
	// destination each emit their own event, with themselves as `source`,
	// as in the change perspective. A duplicate registration of one BEE
	// collapses.
	r := &BasicEventElementRouter{
		Index: indexWith(
			beeElem("urn:sm:1", "Prop_A", "Evt_1", "same/topic"),
			beeElem("urn:sm:1", "Prop_A", "Evt_2", "same/topic"),
			beeElem("urn:sm:1", "Prop_A", "Evt_2", "same/topic"),
		),
		Perspective: PerspectiveObservable,
	}
	got := routedBEEs(routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A")))
	if want := []string{"urn:sm:1/Evt_1", "urn:sm:1/Evt_2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("routed to %v, want %v", got, want)
	}
}

// Observable mode enriches the translated event with the registered
// observable's semantic ID when the observable carries none itself.
func TestRoute_ObservableMode_CarriesObservableSemanticID(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.ObservedSemanticID = semRefMap("urn:sem:observable")
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if !reflect.DeepEqual(refMap(out[0].Envelope.ObservableSemanticID), reg.ObservedSemanticID) {
		t.Errorf("ObservableSemanticID = %v, want the registration's", refMap(out[0].Envelope.ObservableSemanticID))
	}
}

// Change mode never takes observableSemanticId from the registration: the
// payload layer derives it from the changed element itself.
func TestRoute_ChangeMode_NoObservableSemanticIDFromRegistration(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "Evt", "t")
	reg.ObservedSemanticID = semRefMap("urn:sem:observable")
	r := &BasicEventElementRouter{Index: indexWith(reg)}
	out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 routed event", out)
	}
	if refMap(out[0].Envelope.ObservableSemanticID) != nil {
		t.Errorf("ObservableSemanticID = %v, want nil in change mode", refMap(out[0].Envelope.ObservableSemanticID))
	}
}

// Both perspectives copy the matched BEE's own semanticId into the event. A
// semanticId that names no change type (here a domain meaning) restricts
// nothing: the BEE fires for every kind of change, including a delete.
func TestRoute_SourceSemanticIDIsTheBEEsInBothPerspectives(t *testing.T) {
	for _, persp := range []Perspective{PerspectiveChange, PerspectiveObservable} {
		reg := beeElem("urn:sm:1", "Prop_A", "OnOverTemperature", "t")
		reg.SemanticID = semRefMap("urn:sem:OverTemperature")
		r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: persp}
		del := smeEventWithPath("urn:sm:1", "Prop_A")
		del.Type = event.SmeDeleted
		out := routeDests(t, r, del)
		if len(out) != 1 {
			t.Fatalf("%s: Route = %v, want 1 routed event (a domain semanticId restricts nothing)", persp, out)
		}
		if !reflect.DeepEqual(refMap(out[0].Envelope.SourceSemanticID), reg.SemanticID) {
			t.Errorf("%s: SourceSemanticID = %v, want the BEE's semanticId", persp, refMap(out[0].Envelope.SourceSemanticID))
		}
	}
}

// dpBEEs models one observed element the Discussion Paper way: one BEE per
// change type, all towards the same destination.
func dpBEEs(observedPath string) []scanner.DiscoveredEventElement {
	var regs []scanner.DiscoveredEventElement
	for _, c := range []struct{ bee, iri string }{
		{"OnCreate", event.IRIChangeTypeCreated},
		{"OnUpdate", event.IRIChangeTypeUpdated},
		{"OnDelete", event.IRIChangeTypeDeleted},
	} {
		reg := beeElem("urn:sm:1", observedPath, c.bee, "t")
		reg.SemanticID = semRefMap(c.iri)
		regs = append(regs, reg)
	}
	return regs
}

func routedBEEs(out []mirror.RoutedEvent) []string {
	var got []string
	for _, re := range out {
		src := refMap(re.Envelope.Source)
		got = append(got, event.ObservableReferenceID(src))
	}
	return got
}

// A BEE whose semanticId is a recognised change-type IRI reports only that
// kind of change (change perspective), so no event pairs a "delete" change
// type with an "update" sourceSemanticId.
func TestRoute_ChangeMode_ChangeTypeIRIRestrictsBEE(t *testing.T) {
	for _, tc := range []struct {
		typ  event.SubmodelEventType
		want string
	}{
		{event.SmeCreated, "urn:sm:1/OnCreate"},
		{event.SmeUpdated, "urn:sm:1/OnUpdate"},
		{event.SmeDeleted, "urn:sm:1/OnDelete"},
	} {
		r := &BasicEventElementRouter{Index: indexWith(dpBEEs("Prop_A")...)}
		ev := smeEventWithPath("urn:sm:1", "Prop_A")
		ev.Type = tc.typ
		if got := routedBEEs(routeDests(t, r, ev)); !reflect.DeepEqual(got, []string{tc.want}) {
			t.Errorf("%v: routed to %v, want only %s", tc.typ, got, tc.want)
		}
	}
}

// In the observable perspective the restriction applies to the translated
// lifecycle, not the raw change: a child's delete below the observed
// container is an update of it, so of the three DP-style BEEs on that
// container only OnUpdate emits, and only OnDelete when the container itself
// is deleted.
func TestRoute_ObservableMode_ChangeTypeIRIRestrictsTranslatedLifecycle(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(dpBEEs("SMC_1")...), Perspective: PerspectiveObservable}
	child := &event.SubmodelEvent{
		Type: event.SmeDeleted, SubmodelID: "urn:sm:1", ElementIDShortPath: "SMC_1.P", Timestamp: time.Now(),
	}
	if got := routedBEEs(routeDests(t, r, child)); !reflect.DeepEqual(got, []string{"urn:sm:1/OnUpdate"}) {
		t.Errorf("child delete below the observable routed to %v, want only OnUpdate (the container was updated)", got)
	}

	gone := &event.SubmodelEvent{
		Type: event.SmeDeleted, SubmodelID: "urn:sm:1", ElementIDShortPath: "SMC_1", Timestamp: time.Now(),
	}
	if got := routedBEEs(routeDests(t, r, gone)); !reflect.DeepEqual(got, []string{"urn:sm:1/OnDelete"}) {
		t.Errorf("observable deleted, routed to %v, want only OnDelete", got)
	}
}

// An unrestricted BEE next to restricted ones on the same observable and
// destination receives every kind of change, beside the restricted BEE that
// admits it; the restricted BEEs that do not admit it emit nothing.
func TestRoute_ObservableMode_UnrestrictedBEEBesideRestrictedOnes(t *testing.T) {
	regs := append(dpBEEs("SMC_1"), beeElem("urn:sm:1", "SMC_1", "OnAny", "t"))
	r := &BasicEventElementRouter{Index: indexWith(regs...), Perspective: PerspectiveObservable}
	created := &event.SubmodelEvent{
		Type: event.SmeCreated, SubmodelID: "urn:sm:1", ElementIDShortPath: "SMC_1",
		Element: buildSMC("SMC_1", buildProp("P")), Timestamp: time.Now(),
	}
	got := routedBEEs(routeDests(t, r, created))
	if want := []string{"urn:sm:1/OnAny", "urn:sm:1/OnCreate"}; !reflect.DeepEqual(got, want) {
		t.Errorf("create routed to %v, want %v", got, want)
	}
}

// The adapter's configured vocabulary restricts a BEE just like the
// Discussion Paper's IRIs do.
func TestRoute_ConfiguredChangeTypeIRIRestrictsBEE(t *testing.T) {
	reg := beeElem("urn:sm:1", "Prop_A", "OnDeleted", "t")
	reg.SemanticID = semRefMap("urn:ct:Deleted")
	r := &BasicEventElementRouter{
		Index:       indexWith(reg),
		ChangeTypes: event.ChangeTypeSemantics{Created: "urn:ct:Created", Updated: "urn:ct:Updated", Deleted: "urn:ct:Deleted"},
	}
	if out := routeDests(t, r, smeEventWithPath("urn:sm:1", "Prop_A")); len(out) != 0 {
		t.Errorf("update routed to a BEE restricted to deletes: %v", out)
	}
	del := smeEventWithPath("urn:sm:1", "Prop_A")
	del.Type = event.SmeDeleted
	if out := routeDests(t, r, del); len(out) != 1 {
		t.Errorf("delete not routed to the BEE restricted to deletes: %v", out)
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

// TestRoute_ObservableMode_NestedUpdateViaSMEExpansion: SME expansion reports
// the change at the changed leaf "SMC_1.P" (before element granularity, at its
// top-level container "SMC_1", which made this case 9), so the registration
// observing "SMC_1.P" is an exact match (matrix case 2).
func TestRoute_ObservableMode_NestedUpdateViaSMEExpansion(t *testing.T) {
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
	// Payload: the changed element itself.
	if got.Element == nil || got.Element.IDShort() == nil || *got.Element.IDShort() != "P" {
		t.Errorf("payload element = %v, want the extracted observable P", got.Element)
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "SMC_1", "SubmodelElement", "P")
	if !reflect.DeepEqual(refMap(out[0].Envelope.Observable), want) {
		t.Errorf("ObservableOverride = %v, want %v", refMap(out[0].Envelope.Observable), want)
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
	// The translation builds a new event; the original is left as it was.
	if out[0].Event == event.Event(ev) || ev.Type != event.SmeUpdated || ev.ElementIDShortPath != "SMC_1.P" || ev.Element != aastypes.ISubmodelElement(p) {
		t.Errorf("original event mutated or reused: %+v", ev)
	}
}

// TestRoute_SMEExpansion_RemovedElementEmitsSmeDeleted proves that a full-
// document update removing a top-level element surfaces the removal as an
// SmeDeleted alongside the other changes — a removed element must not be
// silently dropped by the expansion diff (observable-mode contract).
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

// TestRoute_ObservableMode_AASLevelObservation_NotRoutable proves that a
// registration whose observed reference resolves to ObservedKind
// "AssetAdministrationShell" (the IDTA Sec. 5.3 case) is indexed under the
// same whole-submodel key as a genuine ObservedKind "Submodel" registration
// (both have ObservedIDShortPath == ""), but the observable
// perspective must not treat it as observing this submodel: it must neither
// emit its own SmUpdated for an unrelated submodel-level change, nor
// dedup-shadow the legitimate whole-submodel registration on the same
// (topic, broker).
func TestRoute_ObservableMode_AASLevelObservation_NotRoutable(t *testing.T) {
	aasLevel := beeElem("urn:sm:1", "", "Evt_1", "same/topic")
	aasLevel.ObservedKind = "AssetAdministrationShell"
	aasLevel.ObservedTargetID = "urn:aas:1"
	legit := beeElem("urn:sm:1", "", "Evt_2", "same/topic")

	r := &BasicEventElementRouter{
		Index:       indexWith(aasLevel, legit),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 event (only the legit whole-submodel registration)", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated", got.Type)
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt_2")
	if !reflect.DeepEqual(srcOf(t, out[0]), want) {
		t.Errorf("SourceReference = %v, want the legit registration's BEE %v -- the AAS-level registration must not shadow it in the dedup", srcOf(t, out[0]), want)
	}
}

// TestRoute_ObservableMode_MalformedObservedKind_NotRoutable is the same
// regression for ObservedKind "" (malformed/unsupported observed reference,
// e.g. a leading GlobalReference key) -- the other case
// aasref.ExtractObservedTarget/observedTarget resolve to an empty
// ObservedIDShortPath without it meaning "whole submodel".
func TestRoute_ObservableMode_MalformedObservedKind_NotRoutable(t *testing.T) {
	malformed := beeElem("urn:sm:1", "", "Evt_1", "same/topic")
	malformed.ObservedKind = ""
	legit := beeElem("urn:sm:1", "", "Evt_2", "same/topic")

	r := &BasicEventElementRouter{
		Index:       indexWith(malformed, legit),
		Perspective: PerspectiveObservable,
	}
	out := routeDests(t, r, smEvent("urn:sm:1"))
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 event (only the legit whole-submodel registration)", out)
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "BasicEventElement", "Evt_2")
	if !reflect.DeepEqual(srcOf(t, out[0]), want) {
		t.Errorf("SourceReference = %v, want the legit registration's BEE %v -- the malformed registration must not shadow it in the dedup", srcOf(t, out[0]), want)
	}
}

// TestRoute_ObservableMode_WholeSubmodelObservation_StillEmits is the positive
// control: a registration with ObservedKind "Submodel" (genuine whole-submodel
// observation, ObservedIDShortPath == "") is unaffected by the
// unroutableObservedKind fix and still emits SmCreated/SmUpdated/SmDeleted
// under the observable perspective.
func TestRoute_ObservableMode_WholeSubmodelObservation_StillEmits(t *testing.T) {
	reg := beeElem("urn:sm:1", "", "Evt", "t")
	if reg.ObservedKind != "Submodel" {
		t.Fatalf("test setup: beeElem(\"\") ObservedKind = %q, want Submodel", reg.ObservedKind)
	}
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}

	out := routeDests(t, r, &event.SubmodelEvent{
		Type: event.SmDeleted, SubmodelID: "urn:sm:1", Timestamp: time.Now(),
	})
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.Type != event.SmDeleted {
		t.Errorf("Type = %v, want SmDeleted", got.Type)
	}
}

// crossSubmodelBeeElem builds a registration whose BasicEventElement lives in
// containingSubmodelID but whose observed reference names a different
// submodel (targetID) -- the cross-submodel case, matchable end-to-end
// because the index keys on the observed target. Mirrors beeElem/crossElem
// (index_test.go) with an explicit target.
func crossSubmodelBeeElem(containingSubmodelID, targetID, observedPath, beePath, topic string) scanner.DiscoveredEventElement {
	e := beeElem(containingSubmodelID, observedPath, beePath, topic)
	e.ObservedTargetID = targetID
	return e
}

// TestRoute_CrossSubmodel_EndToEnd proves the cross-submodel routing:
// a BasicEventElement whose BEE lives in submodel A but whose `observed`
// Reference names submodel B must fire when B changes, in both perspectives
// -- through the full Route/routeToDestinations/Index.Lookup path, not just
// at the Index unit level (see index_test.go's TestLookup_CrossSubmodelMatch
// for the Index-only equivalent).
func TestRoute_CrossSubmodel_EndToEnd(t *testing.T) {
	reg := crossSubmodelBeeElem("urn:sm:A", "urn:sm:B", "", "Events.Evt", "cross/topic")

	t.Run("PerspectiveChange", func(t *testing.T) {
		r := &BasicEventElementRouter{Index: indexWith(reg)}
		out := routeDests(t, r, smEvent("urn:sm:B"))
		if len(out) != 1 {
			t.Fatalf("Route = %v, want 1 routed event", out)
		}
		got := srcOf(t, out[0])
		want := event.ModelReference("Submodel", "urn:sm:A", "SubmodelElement", "Events", "BasicEventElement", "Evt")
		if !reflect.DeepEqual(got, want) {
			t.Errorf("SourceReference = %v, want %v (the containing submodel A, not the observed target B)", got, want)
		}
		// A itself must not be treated as the observed target.
		if out := routeDests(t, r, smEvent("urn:sm:A")); len(out) != 0 {
			t.Errorf("Route(urn:sm:A) = %v, want 0 events (A only contains the BEE, it is not observed)", out)
		}
	})

	t.Run("PerspectiveObservable", func(t *testing.T) {
		r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}
		out := routeDests(t, r, &event.SubmodelEvent{
			Type: event.SmUpdated, SubmodelID: "urn:sm:B", Timestamp: time.Now(),
		})
		if len(out) != 1 {
			t.Fatalf("Route = %v, want 1 event", out)
		}
		if got := out[0].Event.(*event.SubmodelEvent); got.Type != event.SmUpdated {
			t.Errorf("Type = %v, want SmUpdated", got.Type)
		}
	})
}

// propValueIn returns the value of SMC_1.P in a submodel built by smWithSMC.
func propValueIn(t *testing.T, sm aastypes.ISubmodel) string {
	t.Helper()
	el := findElementAtPath(sm.SubmodelElements(), "SMC_1.P")
	p, ok := el.(aastypes.IProperty)
	if !ok || p.Value() == nil {
		t.Fatalf("submodel %s has no SMC_1.P value", sm.ID())
	}
	return *p.Value()
}

// A change below a whole-submodel observable in another submodel, routed
// while the pipeline lags behind two commits: each routed event's payload is
// the observed submodel as its own commit left it, read from the post-image
// the source attached -- not the later commit's state, and not the changed
// child alone.
func TestRoute_ObservableMode_ChangeBelowPayloadIsEachCommitsPostImage(t *testing.T) {
	reg := crossSubmodelBeeElem("urn:sm:A", "urn:sm:B", "", "Events.Evt", "obs")
	r := &BasicEventElementRouter{Index: indexWith(reg), Perspective: PerspectiveObservable}

	first, second := smWithSMC("urn:sm:B", "one"), smWithSMC("urn:sm:B", "two")
	var outs [][]mirror.RoutedEvent
	for _, post := range []aastypes.ISubmodel{first, second} {
		outs = append(outs, routeDests(t, r, &event.SubmodelEvent{
			Type: event.SmeUpdated, SubmodelID: "urn:sm:B", ElementIDShortPath: "SMC_1",
			Element: post.SubmodelElements()[0], Submodel: post, Timestamp: time.Now(),
		}))
	}
	for i, want := range []string{"one", "two"} {
		if len(outs[i]) != 1 {
			t.Fatalf("event %d: Route = %v, want 1 event", i+1, outs[i])
		}
		got := outs[i][0].Event.(*event.SubmodelEvent)
		if got.Type != event.SmUpdated || got.Submodel == nil || got.Element != nil {
			t.Fatalf("event %d: %v Submodel %v Element %v, want SmUpdated with the submodel", i+1, got.Type, got.Submodel, got.Element)
		}
		if v := propValueIn(t, got.Submodel); v != want {
			t.Errorf("event %d: payload SMC_1.P = %q, want %q (its own commit)", i+1, v, want)
		}
		p, err := event.ToIDTAPayload(got, outs[i][0].Envelope, event.ChangeTypeSemantics{Created: "C", Updated: "U", Deleted: "D"})
		if err != nil {
			t.Fatal(err)
		}
		if m, ok := p.Payload.(map[string]any); !ok || m["id"] != "urn:sm:B" {
			t.Errorf("event %d: wire payload = %v, want the whole submodel urn:sm:B", i+1, p.Payload)
		}
	}
}

// SME expansion in the observable perspective: the element events derived
// from a whole-submodel update carry that update's submodel, so a
// whole-submodel observable receives the submodel as the update left it.
func TestRoute_ObservableMode_SMEExpansionCarriesTheUpdatesSubmodel(t *testing.T) {
	r := &BasicEventElementRouter{
		Index:       indexWith(beeElem("urn:sm:1", "", "Evt", "t")),
		Perspective: PerspectiveObservable,
	}
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithSMC("urn:sm:1", "old"), Timestamp: time.Now(),
	})
	update := smWithSMC("urn:sm:1", "new")
	out := routeDests(t, r, &event.SubmodelEvent{Type: event.SmUpdated, Submodel: update, Timestamp: time.Now()})
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 translated event", out)
	}
	got := out[0].Event.(*event.SubmodelEvent)
	if got.Type != event.SmUpdated || got.Submodel != update {
		t.Fatalf("event = %v with Submodel %v, want SmUpdated with the update's submodel", got.Type, got.Submodel)
	}
}

// The same expansion in the change perspective still delivers the changed
// element, never the attached submodel: the leaf SMC_1.P that changed, not
// its container.
func TestRoute_ChangeMode_SMEExpansionPayloadIsTheElement(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(beeElem("urn:sm:1", "", "Evt", "t"))}
	_, _ = r.Route(context.Background(), &event.SubmodelEvent{
		Type: event.SmCreated, Submodel: smWithSMC("urn:sm:1", "old"), Timestamp: time.Now(),
	})
	out := routeDests(t, r, &event.SubmodelEvent{Type: event.SmUpdated, Submodel: smWithSMC("urn:sm:1", "new"), Timestamp: time.Now()})
	if len(out) != 1 {
		t.Fatalf("Route = %v, want 1 event", out)
	}
	p, err := event.ToIDTAPayload(out[0].Event, out[0].Envelope, event.ChangeTypeSemantics{Created: "C", Updated: "U", Deleted: "D"})
	if err != nil {
		t.Fatal(err)
	}
	m, ok := p.Payload.(map[string]any)
	if !ok || m["idShort"] != "P" || m["id"] != nil {
		t.Errorf("wire payload = %v, want the element SMC_1.P", p.Payload)
	}
	if got := out[0].Event.(*event.SubmodelEvent).ElementIDShortPath; got != "SMC_1.P" {
		t.Errorf("path = %q, want SMC_1.P", got)
	}
}
