package route

import (
	"reflect"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

var translateTS = time.Date(2026, 7, 11, 12, 0, 0, 0, time.UTC)

// regObserving returns a registration for urn:sm:1 observing the given path.
func regObserving(observedPath string) scanner.DiscoveredEventElement {
	kind := "SubmodelElement"
	if observedPath == "" {
		kind = "Submodel"
	}
	return scanner.DiscoveredEventElement{
		SubmodelID:              "urn:sm:1",
		ObservedIDShortPath:     observedPath,
		ObservedKind:            kind,
		ObservedTargetID:        "urn:sm:1",
		EventElementIDShortPath: "Evt",
		MessageTopic:            "t",
	}
}

// smeChange builds an SME-level change event at the given path.
func smeChange(t event.SubmodelEventType, path string, elem aastypes.ISubmodelElement) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:               t,
		SubmodelID:         "urn:sm:1",
		Element:            elem,
		ElementIDShortPath: path,
		Timestamp:          translateTS,
	}
}

// smChange builds a submodel-level change event (changePath "").
func smChange(t event.SubmodelEventType, sm aastypes.ISubmodel) *event.SubmodelEvent {
	return &event.SubmodelEvent{
		Type:       t,
		Submodel:   sm,
		SubmodelID: "urn:sm:1",
		Timestamp:  translateTS,
	}
}

// wantType asserts the translated event's type and common invariants.
func wantType(t *testing.T, got *translated, wantType event.SubmodelEventType, reg scanner.DiscoveredEventElement) {
	t.Helper()
	if got == nil {
		t.Fatalf("translateObservable = nil, want %v", wantType)
	}
	if got.Type != wantType {
		t.Errorf("Type = %v, want %v", got.Type, wantType)
	}
	if got.SubmodelID != "urn:sm:1" {
		t.Errorf("SubmodelID = %q, want urn:sm:1", got.SubmodelID)
	}
	if got.ElementIDShortPath != reg.ObservedIDShortPath {
		t.Errorf("ElementIDShortPath = %q, want %q", got.ElementIDShortPath, reg.ObservedIDShortPath)
	}
	if !got.Timestamp.Equal(translateTS) {
		t.Errorf("Timestamp = %v, want carried over %v", got.Timestamp, translateTS)
	}
	if got.ObservableOverride == nil {
		t.Error("ObservableOverride is nil, want the registered observable")
	} else if ref := event.ObservableReferenceID(got.ObservableOverride); reg.ObservedIDShortPath != "" && ref != "urn:sm:1/"+perLevel(reg.ObservedIDShortPath) {
		t.Errorf("ObservableOverride = %q, want urn:sm:1/%s (one key per level)", ref, perLevel(reg.ObservedIDShortPath))
	}
}

// perLevel renders an idShort path the way ObservableReferenceID joins a
// reference with one key per level: "SMC_1.P" -> "SMC_1/P",
// "SML_1[1]" -> "SML_1/1".
func perLevel(path string) string {
	return strings.NewReplacer(".", "/", "[", "/", "]", "").Replace(path)
}

func TestTranslate_Case01_ExactCreated(t *testing.T) {
	reg := regObserving("P")
	got := translateT(t, smeChange(event.SmeCreated, "P", buildProp("P")), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmeCreated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the event's own post-image", got.Element)
	}
}

func TestTranslate_Case02_ExactUpdated(t *testing.T) {
	reg := regObserving("P")
	got := translateT(t, smeChange(event.SmeUpdated, "P", buildProp("P")), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmeUpdated, reg)
}

func TestTranslate_Case03_ExactDeleted(t *testing.T) {
	reg := regObserving("P")
	got := translateT(t, smeChange(event.SmeDeleted, "P", nil), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmeDeleted, reg)
	if got.Element != nil {
		t.Errorf("Element = %v, want nil for a deleted lifecycle", got.Element)
	}
}

func TestTranslate_Case04_ChildCreated_ContainerUpdated(t *testing.T) {
	reg := regObserving("SMC_1")
	child := buildProp("P")
	got := translateT(t, smeChange(event.SmeCreated, "SMC_1.P", child), "urn:sm:1", "SMC_1.P", reg)
	wantType(t, got, event.SmeUpdated, reg)
	// Fallback payload: the changed element (the observable's full state is
	// not in the event).
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the changed child element", got.Element)
	}
}

// valuedProp returns a string Property with a value, so a test can tell which
// commit's state a payload shows.
func valuedProp(idShort, value string) *aastypes.Property {
	p := buildProp(idShort)
	p.SetValue(strptr(value))
	return p
}

// semRef is the IReference form of semRefMap.
func semRef(iri string) aastypes.IReference {
	return aastypes.NewReference(aastypes.ReferenceTypesExternalReference,
		[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesGlobalReference, iri)})
}

// postImageOf returns a submodel urn:sm:1 with the given top-level elements
// and a semanticId, standing for the post-image a source attaches.
func postImageOf(elems ...aastypes.ISubmodelElement) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSemanticID(semRef("urn:sem:sm"))
	sm.SetSubmodelElements(elems)
	return sm
}

// withPostImage attaches sm to an element change event, as a source does in
// the observable perspective.
func withPostImage(ev *event.SubmodelEvent, sm aastypes.ISubmodel) *event.SubmodelEvent {
	ev.Submodel = sm
	return ev
}

// Case 4 on a whole-submodel observable: the payload is the submodel as the
// event's commit left it, and observableSemanticId is the submodel's.
func TestTranslate_Case04_ChildCreated_PostImage_SubmodelKind(t *testing.T) {
	reg := regObserving("")
	sm := postImageOf(valuedProp("P", "1"), valuedProp("Q", "x"))

	got := translateT(t, withPostImage(smeChange(event.SmeCreated, "P", sm.SubmodelElements()[0]), sm), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmUpdated, reg)
	if got.Submodel != sm {
		t.Errorf("Submodel = %v, want the event's post-image", got.Submodel)
	}
	if got.Element != nil {
		t.Errorf("Element = %v, want nil (the observable is the submodel)", got.Element)
	}
	if !reflect.DeepEqual(got.ObservableSemanticID, semRefMap("urn:sem:sm")) {
		t.Errorf("ObservableSemanticID = %v, want the submodel's", got.ObservableSemanticID)
	}
}

// Case 4 on a container observable: the payload is the container extracted
// from the post-image, not the changed child.
func TestTranslate_Case04_ChildCreated_PostImage_ElementKind(t *testing.T) {
	reg := regObserving("SMC_1")
	smc := buildSMC("SMC_1", valuedProp("P", "1"))
	smc.SetSemanticID(semRef("urn:sem:smc"))
	sm := postImageOf(smc)

	got := translateT(t, withPostImage(smeChange(event.SmeCreated, "SMC_1.P", buildProp("P")), sm), "urn:sm:1", "SMC_1.P", reg)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element != smc {
		t.Errorf("Element = %v, want SMC_1 from the post-image, not the changed child", got.Element)
	}
	if got.Submodel != nil {
		t.Errorf("Submodel = %v, want nil (the observable is SMC_1)", got.Submodel)
	}
	if !reflect.DeepEqual(got.ObservableSemanticID, semRefMap("urn:sem:smc")) {
		t.Errorf("ObservableSemanticID = %v, want SMC_1's", got.ObservableSemanticID)
	}
}

// A BasicEventElement in another submodel observing urn:sm:1 as a whole: the
// payload is urn:sm:1's post-image, the state of the routed commit.
func TestTranslate_Case04_PostImage_CrossSubmodelObservable(t *testing.T) {
	reg := regObserving("")
	reg.SubmodelID = "urn:sm:bee"
	sm := postImageOf(valuedProp("P", "7"))

	got := translateT(t, withPostImage(smeChange(event.SmeUpdated, "P", sm.SubmodelElements()[0]), sm), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmUpdated, reg)
	if got.Submodel != sm {
		t.Errorf("Submodel = %v, want urn:sm:1's post-image", got.Submodel)
	}
}

// The pipeline lags: two updates of urn:sm:1 are routed back to back, each
// with its own post-image. Each translated event carries the state of its own
// commit -- the second commit's state never shows up in the first event.
func TestTranslate_Case05_LaggingPipelineKeepsEachCommitsState(t *testing.T) {
	reg := regObserving("")
	first := postImageOf(valuedProp("P", "1"))
	second := postImageOf(valuedProp("P", "2"))
	ev1 := withPostImage(smeChange(event.SmeUpdated, "P", first.SubmodelElements()[0]), first)
	ev2 := withPostImage(smeChange(event.SmeUpdated, "P", second.SubmodelElements()[0]), second)

	got1 := translateT(t, ev1, "urn:sm:1", "P", reg)
	got2 := translateT(t, ev2, "urn:sm:1", "P", reg)
	for i, c := range []struct {
		got  *translated
		want string
	}{{got1, "1"}, {got2, "2"}} {
		p, ok := c.got.Submodel.SubmodelElements()[0].(aastypes.IProperty)
		if !ok || p.Value() == nil || *p.Value() != c.want {
			t.Errorf("event %d: payload P = %v, want %s (its own commit)", i+1, c.got.Submodel.SubmodelElements()[0], c.want)
		}
	}
}

// Case 6 on a whole-submodel observable: a deleted child still leaves the
// submodel, whose post-image (without the child) is the payload.
func TestTranslate_Case06_ChildDeleted_PostImage(t *testing.T) {
	reg := regObserving("")
	sm := postImageOf(valuedProp("Q", "x"))

	got := translateT(t, withPostImage(smeChange(event.SmeDeleted, "P", nil), sm), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmUpdated, reg)
	if got.Submodel != sm {
		t.Errorf("Submodel = %v, want the post-image without the deleted child", got.Submodel)
	}
}

// Without a post-image (a source or mode that does not attach one) the
// payload falls back to the changed child, and observableSemanticId keeps
// the registration's default.
func TestTranslate_Case04_NoPostImage_FallsBackToChangedChild(t *testing.T) {
	for _, reg := range []scanner.DiscoveredEventElement{regObserving("SMC_1"), regObserving("")} {
		child := buildProp("P")
		path := "SMC_1.P"
		if reg.ObservedIDShortPath == "" {
			path = "P"
		}
		got := translateT(t, smeChange(event.SmeCreated, path, child), "urn:sm:1", path, reg)
		if got.Element != child || got.Submodel != nil {
			t.Errorf("observed %q: Element %v Submodel %v, want the changed child only", reg.ObservedIDShortPath, got.Element, got.Submodel)
		}
		if got.ObservableSemanticID != nil {
			t.Errorf("observed %q: ObservableSemanticID = %v, want the registration's (none)", reg.ObservedIDShortPath, got.ObservableSemanticID)
		}
	}
}

// An observed path that does not resolve in the post-image (a dangling
// registration) falls back to the changed child rather than an empty payload.
func TestTranslate_Case04_PostImage_UnresolvedPath_FallsBack(t *testing.T) {
	reg := regObserving("SMC_1")
	child := buildProp("P")
	got := translateT(t, withPostImage(smeChange(event.SmeCreated, "SMC_1.P", child), postImageOf(valuedProp("Other", "x"))),
		"urn:sm:1", "SMC_1.P", reg)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element != child {
		t.Errorf("Element = %v, want the changed child element (unresolved path must fall back)", got.Element)
	}
}

func TestTranslate_Case05_ChildUpdated_ContainerUpdated(t *testing.T) {
	reg := regObserving("SMC_1")
	got := translateT(t, smeChange(event.SmeUpdated, "SMC_1.P", buildProp("P")), "urn:sm:1", "SMC_1.P", reg)
	wantType(t, got, event.SmeUpdated, reg)
}

func TestTranslate_Case06_ChildDeleted_ContainerUpdated(t *testing.T) {
	reg := regObserving("SMC_1")
	got := translateT(t, smeChange(event.SmeDeleted, "SMC_1.P", nil), "urn:sm:1", "SMC_1.P", reg)
	wantType(t, got, event.SmeUpdated, reg)
}

func TestTranslate_Case07_ParentCreated_ObservablePresent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("P"))
	got := translateT(t, smeChange(event.SmeCreated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg)
	wantType(t, got, event.SmeCreated, reg)
	// Payload: the observable extracted from the parent's post-image.
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the extracted observable P", got.Element)
	}
}

func TestTranslate_Case08_ParentCreated_ObservableAbsent_NoEvent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("Other"))
	got := translateT(t, smeChange(event.SmeCreated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg)
	if got != nil {
		t.Fatalf("translateObservable = %+v, want nil (case 8)", got)
	}
}

func TestTranslate_Case09_ParentUpdated_ObservablePresent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("P"))
	got := translateT(t, smeChange(event.SmeUpdated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the extracted observable P", got.Element)
	}
}

func TestTranslate_Case10_ParentUpdated_ObservableAbsent_SpuriousDelete(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("Other"))
	got := translateT(t, smeChange(event.SmeUpdated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg)
	// SPEC "Randfall 10": absent from the post-image on an update emits
	// deleted — a real deletion must never be lost; consumers treat deletes
	// idempotently.
	wantType(t, got, event.SmeDeleted, reg)
	if got.Element != nil {
		t.Errorf("Element = %v, want nil for a deleted lifecycle", got.Element)
	}
}

func TestTranslate_Case11_ParentDeleted(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateT(t, smeChange(event.SmeDeleted, "SMC_1", nil), "urn:sm:1", "SMC_1", reg)
	wantType(t, got, event.SmeDeleted, reg)
}

func TestTranslate_Case11_SubmodelDeleted_EmptyChangePath(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateT(t, smChange(event.SmDeleted, nil), "urn:sm:1", "", reg)
	wantType(t, got, event.SmeDeleted, reg)
}

func TestTranslate_Case12_UnrelatedBranch_NoEvent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateT(t, smeChange(event.SmeUpdated, "Other.X", buildProp("X")), "urn:sm:1", "Other.X", reg)
	if got != nil {
		t.Fatalf("translateObservable = %+v, want nil (case 12)", got)
	}
}

// A BEE with an empty observed path observes the whole submodel: SME events
// fall into cases 4–6 (container updated), SM events into cases 1–3.
func TestTranslate_EmptyObservedPath_SMEEvent_SmUpdated(t *testing.T) {
	reg := regObserving("")
	got := translateT(t, smeChange(event.SmeCreated, "P", buildProp("P")), "urn:sm:1", "P", reg)
	wantType(t, got, event.SmUpdated, reg)
	if ref := event.ObservableReferenceID(got.ObservableOverride); ref != "urn:sm:1" {
		t.Errorf("ObservableOverride = %q, want urn:sm:1 (whole submodel)", ref)
	}
	// Fallback payload: the changed element.
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the changed element", got.Element)
	}
}

func TestTranslate_EmptyObservedPath_SMEvent_Exact(t *testing.T) {
	reg := regObserving("")
	sm := aastypes.NewSubmodel("urn:sm:1")
	got := translateT(t, smChange(event.SmCreated, sm), "urn:sm:1", "", reg)
	wantType(t, got, event.SmCreated, reg)
	if got.Submodel == nil {
		t.Error("Submodel is nil, want the event's own post-image")
	}
}

// SmCreated/SmUpdated at submodel level exercise cases 7–10 for deep
// registrations against the full-submodel post-image.
func TestTranslate_SubmodelUpdated_DeepObservable_Present(t *testing.T) {
	reg := regObserving("SMC_1.P")
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{buildSMC("SMC_1", buildProp("P"))})
	got := translateT(t, smChange(event.SmUpdated, sm), "urn:sm:1", "", reg)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the extracted observable P", got.Element)
	}
}

func TestTranslate_SubmodelUpdated_DeepObservable_Absent_SpuriousDelete(t *testing.T) {
	reg := regObserving("SMC_1.P")
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{buildSMC("SMC_1")})
	got := translateT(t, smChange(event.SmUpdated, sm), "urn:sm:1", "", reg)
	wantType(t, got, event.SmeDeleted, reg)
}

// SML bracket path existence check against a changed element's post-image.
func TestTranslate_SMLBracketPath_Present(t *testing.T) {
	reg := regObserving("SML_1[1]")
	sml := buildSML("SML_1", buildProp("A"), buildProp("B"))
	got := translateT(t, smeChange(event.SmeUpdated, "SML_1", sml), "urn:sm:1", "SML_1", reg)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "B" {
		t.Errorf("Element = %v, want SML_1[1] (B)", got.Element)
	}
}

func TestTranslate_SMLBracketPath_Absent_SpuriousDelete(t *testing.T) {
	reg := regObserving("SML_1[5]")
	sml := buildSML("SML_1", buildProp("A"))
	got := translateT(t, smeChange(event.SmeUpdated, "SML_1", sml), "urn:sm:1", "SML_1", reg)
	wantType(t, got, event.SmeDeleted, reg)
}

// A parent update without a post-image (nil Element/Submodel) counts as
// absent — case 10, not a crash.
func TestTranslate_MissingPostImage_CountsAsAbsent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateT(t, smeChange(event.SmeUpdated, "SMC_1", nil), "urn:sm:1", "SMC_1", reg)
	wantType(t, got, event.SmeDeleted, reg)

	regDeep := regObserving("X.Y")
	gotSm := translateT(t, smChange(event.SmUpdated, nil), "urn:sm:1", "", regDeep)
	wantType(t, gotSm, event.SmeDeleted, regDeep)
}

func semRefMap(iri string) map[string]any {
	return map[string]any{"type": "ExternalReference", "keys": []any{map[string]any{"type": "GlobalReference", "value": iri}}}
}

// Without the observable's own semanticId at hand, the translated event
// carries the observed reference's referredSemanticId -- including deleted
// lifecycles, where the registration is the only surviving source.
func TestTranslate_ObservableSemanticID_FromRegistration(t *testing.T) {
	reg := regObserving("P")
	reg.ObservedSemanticID = semRefMap("urn:sem:observable")

	got := translateT(t, smeChange(event.SmeUpdated, "P", buildProp("P")), "urn:sm:1", "P", reg)
	if !reflect.DeepEqual(got.ObservableSemanticID, reg.ObservedSemanticID) {
		t.Errorf("ObservableSemanticID = %v, want the registration's", got.ObservableSemanticID)
	}

	gotDel := translateT(t, smeChange(event.SmeDeleted, "P", nil), "urn:sm:1", "P", reg)
	if !reflect.DeepEqual(gotDel.ObservableSemanticID, reg.ObservedSemanticID) {
		t.Errorf("deleted lifecycle: ObservableSemanticID = %v, want the registration's", gotDel.ObservableSemanticID)
	}
}

// The observable's own semanticId (Part 1: of the referable that defines the
// event's scope) wins over the registration's referredSemanticId.
func TestTranslate_ObservableSemanticID_FromObservableItself(t *testing.T) {
	reg := regObserving("P")
	reg.ObservedSemanticID = semRefMap("urn:sem:declared")
	prop := buildProp("P")
	prop.SetSemanticID(aastypes.NewReference(aastypes.ReferenceTypesExternalReference,
		[]aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesGlobalReference, "urn:sem:actual")}))

	got := translateT(t, smeChange(event.SmeUpdated, "P", prop), "urn:sm:1", "P", reg)
	if !reflect.DeepEqual(got.ObservableSemanticID, semRefMap("urn:sem:actual")) {
		t.Errorf("ObservableSemanticID = %v, want the observable's own semanticId", got.ObservableSemanticID)
	}
}

func TestTranslate_ObservableSemanticID_AbsentStaysEmpty(t *testing.T) {
	got := translateT(t, smeChange(event.SmeUpdated, "P", buildProp("P")), "urn:sm:1", "P", regObserving("P"))
	if got.ObservableSemanticID != nil {
		t.Errorf("ObservableSemanticID = %v, want nil without any semantic ID", got.ObservableSemanticID)
	}
}

// The observable perspective emits the BEE's observed keys exactly as the
// model author wrote them: one key per level, concrete types.
func TestObservableReference_UsesObservedKeys(t *testing.T) {
	reg := regObserving("SMC_1.P")
	reg.ObservedKeys = []aasref.Key{
		{Type: "Submodel", Value: "urn:sm:1"},
		{Type: "SubmodelElementCollection", Value: "SMC_1"},
		{Type: "Property", Value: "P"},
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElementCollection", "SMC_1", "Property", "P")
	if got := observableRefMap(t, reg); !reflect.DeepEqual(got, want) {
		t.Errorf("observableReference = %v, want %v", got, want)
	}
}

// source addresses the BEE one key per level from its typed key chain, and
// falls back to path-derived keys when a backend could not reconstruct it.
func TestSourceReference_KeyChainAndFallback(t *testing.T) {
	reg := scanner.DiscoveredEventElement{
		SubmodelID:              "urn:sm:1",
		EventElementIDShortPath: "Events.Hooks[0]",
		EventElementKeys: []aasref.Key{
			{Type: "SubmodelElementCollection", Value: "Events"},
			{Type: "SubmodelElementList", Value: "Hooks"},
			{Type: "BasicEventElement", Value: "0"},
		},
	}
	want := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElementCollection", "Events",
		"SubmodelElementList", "Hooks", "BasicEventElement", "0")
	if got := sourceRefMap(t, reg); !reflect.DeepEqual(got, want) {
		t.Errorf("sourceReference = %v, want %v", got, want)
	}

	reg.EventElementKeys = nil
	got := sourceRefMap(t, reg)
	wantFb := event.ModelReference("Submodel", "urn:sm:1", "SubmodelElement", "Events",
		"SubmodelElementList", "Hooks", "BasicEventElement", "0")
	if !reflect.DeepEqual(got, wantFb) {
		t.Errorf("sourceReference fallback = %v, want %v", got, wantFb)
	}

	reg.EventElementIDShortPath = ""
	if got := sourceRefMap(t, reg); got != nil {
		t.Errorf("sourceReference without path or keys = %v, want nil", got)
	}
}

func TestObservableReference_RegisteredObservable(t *testing.T) {
	if ref := event.ObservableReferenceID(observableRefMap(t, regObserving("SMC_1.P"))); ref != "urn:sm:1/SMC_1/P" {
		t.Errorf("observableReference = %q, want urn:sm:1/SMC_1/P", ref)
	}
	if ref := event.ObservableReferenceID(observableRefMap(t, regObserving(""))); ref != "urn:sm:1" {
		t.Errorf("observableReference = %q, want urn:sm:1 (whole submodel)", ref)
	}
}

func TestSourceReference(t *testing.T) {
	if ref := event.ObservableReferenceID(sourceRefMap(t, regObserving("P"))); ref != "urn:sm:1/Evt" {
		t.Errorf("sourceReference = %q, want urn:sm:1/Evt", ref)
	}
	noPath := scanner.DiscoveredEventElement{SubmodelID: "urn:sm:1"}
	if got := sourceRefMap(t, noPath); got != nil {
		t.Errorf("sourceReference = %v, want nil when the BEE path is unknown", got)
	}
}
