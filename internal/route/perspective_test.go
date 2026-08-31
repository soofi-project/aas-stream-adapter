package route

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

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
func wantType(t *testing.T, got *event.SubmodelEvent, wantType event.SubmodelEventType, reg scanner.DiscoveredEventElement) {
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
	} else if ref := event.ObservableReferenceID(got.ObservableOverride); reg.ObservedIDShortPath != "" && ref != "urn:sm:1/"+reg.ObservedIDShortPath {
		t.Errorf("ObservableOverride = %q, want urn:sm:1/%s", ref, reg.ObservedIDShortPath)
	}
}

func TestTranslate_Case01_ExactCreated(t *testing.T) {
	reg := regObserving("P")
	got := translateObservable(smeChange(event.SmeCreated, "P", buildProp("P")), "urn:sm:1", "P", reg, nil)
	wantType(t, got, event.SmeCreated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the event's own post-image", got.Element)
	}
}

func TestTranslate_Case02_ExactUpdated(t *testing.T) {
	reg := regObserving("P")
	got := translateObservable(smeChange(event.SmeUpdated, "P", buildProp("P")), "urn:sm:1", "P", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
}

func TestTranslate_Case03_ExactDeleted(t *testing.T) {
	reg := regObserving("P")
	got := translateObservable(smeChange(event.SmeDeleted, "P", nil), "urn:sm:1", "P", reg, nil)
	wantType(t, got, event.SmeDeleted, reg)
	if got.Element != nil {
		t.Errorf("Element = %v, want nil for a deleted lifecycle", got.Element)
	}
}

func TestTranslate_Case04_ChildCreated_ContainerUpdated(t *testing.T) {
	reg := regObserving("SMC_1")
	child := buildProp("P")
	got := translateObservable(smeChange(event.SmeCreated, "SMC_1.P", child), "urn:sm:1", "SMC_1.P", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
	// Fallback payload: the changed element (the observable's full state is
	// not in the event).
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the changed child element", got.Element)
	}
}

func TestTranslate_Case04_ChildCreated_CacheHit_SubmodelKind(t *testing.T) {
	reg := regObserving("")
	sm := aastypes.NewSubmodel("urn:sm:1")
	cache := NewObservedCache()
	cache.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{reg})

	got := translateObservable(smeChange(event.SmeCreated, "P", buildProp("P")), "urn:sm:1", "P", reg, cache)
	wantType(t, got, event.SmUpdated, reg)
	if got.Submodel == nil {
		t.Error("Submodel is nil, want the cached whole document (today's bug: nil)")
	}
}

func TestTranslate_Case04_ChildCreated_CacheHit_ElementKind(t *testing.T) {
	reg := regObserving("SMC_1")
	sm := aastypes.NewSubmodel("urn:sm:1")
	cached := buildSMC("SMC_1", buildProp("Cached"))
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{cached})
	cache := NewObservedCache()
	cache.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{reg})

	got := translateObservable(smeChange(event.SmeCreated, "SMC_1.P", buildProp("P")), "urn:sm:1", "SMC_1.P", reg, cache)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "SMC_1" {
		t.Errorf("Element = %v, want the cached subtree SMC_1, not the changed child", got.Element)
	}
}

func TestTranslate_Case04_ChildCreated_CacheMiss_FallsBackToChangedChild(t *testing.T) {
	reg := regObserving("SMC_1")
	child := buildProp("P")

	// nil cache.
	got := translateObservable(smeChange(event.SmeCreated, "SMC_1.P", child), "urn:sm:1", "SMC_1.P", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the changed child element (nil cache)", got.Element)
	}

	// Empty (non-nil) cache: no entry for this key yet.
	got = translateObservable(smeChange(event.SmeCreated, "SMC_1.P", child), "urn:sm:1", "SMC_1.P", reg, NewObservedCache())
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the changed child element (cold cache)", got.Element)
	}
}

func TestTranslate_Case04_ChildCreated_CacheHit_UnresolvedPath_FallsBack(t *testing.T) {
	reg := regObserving("SMC_1")
	// The cache was refreshed from a document that never actually contained
	// SMC_1 (e.g. it was removed since) -- a dangling registration. Get still
	// reports a hit, but with a nil element; this must be treated like a
	// miss, not emit an empty payload.
	sm := aastypes.NewSubmodel("urn:sm:1")
	cache := NewObservedCache()
	cache.RefreshSubmodel("urn:sm:1", sm, []scanner.DiscoveredEventElement{reg})
	if _, ok := cache.Get(reg.ObservedKind, reg.ObservedTargetID, reg.ObservedIDShortPath); !ok {
		t.Fatal("test setup: expected a cache hit (with an unresolved element)")
	}

	child := buildProp("P")
	got := translateObservable(smeChange(event.SmeCreated, "SMC_1.P", child), "urn:sm:1", "SMC_1.P", reg, cache)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the changed child element (unresolved cache entry must fall back)", got.Element)
	}
}

func TestTranslate_Case05_ChildUpdated_ContainerUpdated(t *testing.T) {
	reg := regObserving("SMC_1")
	got := translateObservable(smeChange(event.SmeUpdated, "SMC_1.P", buildProp("P")), "urn:sm:1", "SMC_1.P", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
}

func TestTranslate_Case06_ChildDeleted_ContainerUpdated(t *testing.T) {
	reg := regObserving("SMC_1")
	got := translateObservable(smeChange(event.SmeDeleted, "SMC_1.P", nil), "urn:sm:1", "SMC_1.P", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
}

func TestTranslate_Case07_ParentCreated_ObservablePresent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("P"))
	got := translateObservable(smeChange(event.SmeCreated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg, nil)
	wantType(t, got, event.SmeCreated, reg)
	// Payload: the observable extracted from the parent's post-image.
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the extracted observable P", got.Element)
	}
}

func TestTranslate_Case08_ParentCreated_ObservableAbsent_NoEvent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("Other"))
	got := translateObservable(smeChange(event.SmeCreated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg, nil)
	if got != nil {
		t.Fatalf("translateObservable = %+v, want nil (case 8)", got)
	}
}

func TestTranslate_Case09_ParentUpdated_ObservablePresent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("P"))
	got := translateObservable(smeChange(event.SmeUpdated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the extracted observable P", got.Element)
	}
}

func TestTranslate_Case10_ParentUpdated_ObservableAbsent_SpuriousDelete(t *testing.T) {
	reg := regObserving("SMC_1.P")
	parent := buildSMC("SMC_1", buildProp("Other"))
	got := translateObservable(smeChange(event.SmeUpdated, "SMC_1", parent), "urn:sm:1", "SMC_1", reg, nil)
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
	got := translateObservable(smeChange(event.SmeDeleted, "SMC_1", nil), "urn:sm:1", "SMC_1", reg, nil)
	wantType(t, got, event.SmeDeleted, reg)
}

func TestTranslate_Case11_SubmodelDeleted_EmptyChangePath(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateObservable(smChange(event.SmDeleted, nil), "urn:sm:1", "", reg, nil)
	wantType(t, got, event.SmeDeleted, reg)
}

func TestTranslate_Case12_UnrelatedBranch_NoEvent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateObservable(smeChange(event.SmeUpdated, "Other.X", buildProp("X")), "urn:sm:1", "Other.X", reg, nil)
	if got != nil {
		t.Fatalf("translateObservable = %+v, want nil (case 12)", got)
	}
}

// A BEE with an empty observed path observes the whole submodel: SME events
// fall into cases 4–6 (container updated), SM events into cases 1–3.
func TestTranslate_EmptyObservedPath_SMEEvent_SmUpdated(t *testing.T) {
	reg := regObserving("")
	got := translateObservable(smeChange(event.SmeCreated, "P", buildProp("P")), "urn:sm:1", "P", reg, nil)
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
	got := translateObservable(smChange(event.SmCreated, sm), "urn:sm:1", "", reg, nil)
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
	got := translateObservable(smChange(event.SmUpdated, sm), "urn:sm:1", "", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "P" {
		t.Errorf("Element = %v, want the extracted observable P", got.Element)
	}
}

func TestTranslate_SubmodelUpdated_DeepObservable_Absent_SpuriousDelete(t *testing.T) {
	reg := regObserving("SMC_1.P")
	sm := aastypes.NewSubmodel("urn:sm:1")
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{buildSMC("SMC_1")})
	got := translateObservable(smChange(event.SmUpdated, sm), "urn:sm:1", "", reg, nil)
	wantType(t, got, event.SmeDeleted, reg)
}

// SML bracket path existence check against a changed element's post-image.
func TestTranslate_SMLBracketPath_Present(t *testing.T) {
	reg := regObserving("SML_1[1]")
	sml := buildSML("SML_1", buildProp("A"), buildProp("B"))
	got := translateObservable(smeChange(event.SmeUpdated, "SML_1", sml), "urn:sm:1", "SML_1", reg, nil)
	wantType(t, got, event.SmeUpdated, reg)
	if got.Element == nil || *got.Element.IDShort() != "B" {
		t.Errorf("Element = %v, want SML_1[1] (B)", got.Element)
	}
}

func TestTranslate_SMLBracketPath_Absent_SpuriousDelete(t *testing.T) {
	reg := regObserving("SML_1[5]")
	sml := buildSML("SML_1", buildProp("A"))
	got := translateObservable(smeChange(event.SmeUpdated, "SML_1", sml), "urn:sm:1", "SML_1", reg, nil)
	wantType(t, got, event.SmeDeleted, reg)
}

// A parent update without a post-image (nil Element/Submodel) counts as
// absent — case 10, not a crash.
func TestTranslate_MissingPostImage_CountsAsAbsent(t *testing.T) {
	reg := regObserving("SMC_1.P")
	got := translateObservable(smeChange(event.SmeUpdated, "SMC_1", nil), "urn:sm:1", "SMC_1", reg, nil)
	wantType(t, got, event.SmeDeleted, reg)

	regDeep := regObserving("X.Y")
	gotSm := translateObservable(smChange(event.SmUpdated, nil), "urn:sm:1", "", regDeep, nil)
	wantType(t, gotSm, event.SmeDeleted, regDeep)
}

// The translated event carries the registered observable's semantic ID from
// the observed reference's referredSemanticId — including deleted
// lifecycles, where the registration is the only surviving source.
func TestTranslate_ObservableSemanticID_FromRegistration(t *testing.T) {
	reg := regObserving("P")
	semID := "urn:sem:observable"
	reg.ObservedSemanticID = &semID

	got := translateObservable(smeChange(event.SmeUpdated, "P", buildProp("P")), "urn:sm:1", "P", reg, nil)
	if got.ObservableSemanticID != semID {
		t.Errorf("ObservableSemanticID = %q, want %q", got.ObservableSemanticID, semID)
	}

	gotDel := translateObservable(smeChange(event.SmeDeleted, "P", nil), "urn:sm:1", "P", reg, nil)
	if gotDel.ObservableSemanticID != semID {
		t.Errorf("deleted lifecycle: ObservableSemanticID = %q, want %q", gotDel.ObservableSemanticID, semID)
	}
}

func TestTranslate_ObservableSemanticID_AbsentStaysEmpty(t *testing.T) {
	got := translateObservable(smeChange(event.SmeUpdated, "P", buildProp("P")), "urn:sm:1", "P", regObserving("P"), nil)
	if got.ObservableSemanticID != "" {
		t.Errorf("ObservableSemanticID = %q, want empty without a registered semantic ID", got.ObservableSemanticID)
	}
}

func TestObservableReference_RegisteredObservable(t *testing.T) {
	if ref := event.ObservableReferenceID(observableReference(regObserving("SMC_1.P"))); ref != "urn:sm:1/SMC_1.P" {
		t.Errorf("observableReference = %q, want urn:sm:1/SMC_1.P", ref)
	}
	if ref := event.ObservableReferenceID(observableReference(regObserving(""))); ref != "urn:sm:1" {
		t.Errorf("observableReference = %q, want urn:sm:1 (whole submodel)", ref)
	}
}

func TestSourceReference(t *testing.T) {
	if ref := event.ObservableReferenceID(sourceReference(regObserving("P"))); ref != "urn:sm:1/Evt" {
		t.Errorf("sourceReference = %q, want urn:sm:1/Evt", ref)
	}
	noPath := scanner.DiscoveredEventElement{SubmodelID: "urn:sm:1"}
	if got := sourceReference(noPath); got != nil {
		t.Errorf("sourceReference = %v, want nil when the BEE path is unknown", got)
	}
}
