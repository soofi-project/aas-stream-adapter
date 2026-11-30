package route

import (
	"fmt"
	"sync"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// mkElem builds a registration for tests; MessageTopic doubles as an
// identity marker to tell registrations apart in assertions. ObservedKind is
// derived from observedPath ("Submodel" when empty, "SubmodelElement"
// otherwise), matching what aasref.ExtractObservedTarget/observedTarget
// resolve for a genuine intra-submodel observation -- observable-perspective
// tests rely on this to distinguish a real whole-submodel registration from an
// unroutable one (route.unroutableObservedKind, perspective.go).
// ObservedTargetID defaults to submodelID, i.e. an intra-submodel
// observation -- the same value the index keyed on before it learned
// cross-submodel observations, so every existing scenario keeps its original
// meaning unless a test overrides ObservedTargetID explicitly for a
// cross-submodel case.
func mkElem(submodelID, observedPath, topic string) scanner.DiscoveredEventElement {
	kind := "SubmodelElement"
	if observedPath == "" {
		kind = "Submodel"
	}
	return scanner.DiscoveredEventElement{
		SubmodelID:          submodelID,
		ObservedTargetID:    submodelID,
		ObservedIDShortPath: observedPath,
		ObservedKind:        kind,
		MessageTopic:        topic,
	}
}

func topics(elems []scanner.DiscoveredEventElement) []string {
	out := make([]string, 0, len(elems))
	for _, e := range elems {
		out = append(out, e.MessageTopic)
	}
	return out
}

func assertTopics(t *testing.T, got []scanner.DiscoveredEventElement, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d registrations %v, want %d %v", len(got), topics(got), len(want), want)
	}
	found := make(map[string]bool, len(got))
	for _, e := range got {
		found[e.MessageTopic] = true
	}
	for _, w := range want {
		if !found[w] {
			t.Fatalf("registrations %v missing %q", topics(got), w)
		}
	}
}

func TestKey(t *testing.T) {
	if got := Key("urn:sm:1", "SMC_1.Property_1"); got != "urn:sm:1/SMC_1.Property_1" {
		t.Fatalf("Key = %q, want %q", got, "urn:sm:1/SMC_1.Property_1")
	}
}

func TestLookup_Empty(t *testing.T) {
	ix := NewIndex()
	if got := ix.Lookup("urn:sm:1", "Prop"); len(got) != 0 {
		t.Fatalf("Lookup on empty index = %v, want empty", got)
	}
	if got := ix.Size(); got != 0 {
		t.Fatalf("Size = %d, want 0", got)
	}
}

func TestReplaceAll_ExactLookup(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:1", "Prop_A", "t2"),
		mkElem("urn:sm:2", "Prop_B", "t3"),
	})

	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"), "t1", "t2")
	assertTopics(t, ix.Lookup("urn:sm:2", "Prop_B"), "t3")
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_B"))
	if got := ix.Size(); got != 3 {
		t.Fatalf("Size = %d, want 3", got)
	}

	// A second ReplaceAll swaps the content completely.
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:3", "Prop_C", "t4"),
	})
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"))
	assertTopics(t, ix.Lookup("urn:sm:3", "Prop_C"), "t4")
	if got := ix.Size(); got != 1 {
		t.Fatalf("Size after second ReplaceAll = %d, want 1", got)
	}
}

func TestLookup_AncestorMatch(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "SMC_1", "container-observer"),
		mkElem("urn:sm:1", "", "submodel-observer"),
		mkElem("urn:sm:2", "SMC_1", "other-submodel"),
	})

	// A change at a leaf inside SMC_1 matches the SMC_1 observer and the
	// whole-submodel observer, but never observers of another submodel.
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_1.Property_1"),
		"container-observer", "submodel-observer")
	// A change at SMC_1 itself matches both, too.
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_1"),
		"container-observer", "submodel-observer")
	// A change elsewhere in the submodel matches only the whole-submodel observer.
	assertTopics(t, ix.Lookup("urn:sm:1", "Other.Path"), "submodel-observer")
	// A submodel-level change (empty path) matches every registration of the
	// submodel — descendant matching, consistent with LookupSubmodel.
	assertTopics(t, ix.Lookup("urn:sm:1", ""), "container-observer", "submodel-observer")
}

func TestLookup_AncestorMatchWithSML(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "SML_1", "list-observer"),
		mkElem("urn:sm:1", "SML_1[0]", "element-observer"),
		mkElem("urn:sm:1", "SML_1[0][1]", "nested-element-observer"),
		mkElem("urn:sm:1", "", "submodel-observer"),
	})

	// Change at SML_1[0].P matches the element observer, the list-observer,
	// and the submodel-observer.
	assertTopics(t, ix.Lookup("urn:sm:1", "SML_1[0].P"),
		"element-observer", "list-observer", "submodel-observer")

	// Change at SML_1 matches the list and submodel observers plus, via
	// descendant matching, the observers of elements inside the list.
	assertTopics(t, ix.Lookup("urn:sm:1", "SML_1"),
		"list-observer", "submodel-observer",
		"element-observer", "nested-element-observer")

	// Change at SML_1[0][1] matches nested, element, list, and submodel observers.
	assertTopics(t, ix.Lookup("urn:sm:1", "SML_1[0][1]"),
		"nested-element-observer", "element-observer", "list-observer", "submodel-observer")

	// Other submodel is not matched.
	assertTopics(t, ix.Lookup("urn:sm:2", "SML_1[0].P"))
}

func TestLookup_DescendantMatch(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "SMC_1.Property_1", "deep-observer"),
		mkElem("urn:sm:2", "SMC_1.Property_1", "other-submodel"),
	})

	// An event at the container SMC_1 matches the deep observer below it
	// (descendant-wise matching).
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_1"), "deep-observer")
	// An event at submodel granularity (empty path) matches every registration.
	assertTopics(t, ix.Lookup("urn:sm:1", ""), "deep-observer")
	// A different top-level container does not match.
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_2"))
	// A sibling deep path does not match.
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_1.Other"))
	// Another submodel is never matched.
	assertTopics(t, ix.Lookup("urn:sm:3", "SMC_1"))
}

func TestLookup_DescendantMatch_SegmentBoundary(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "SMC_10.P", "smc10-observer"),
	})

	// "SMC_1" is a string prefix of "SMC_10.P" but not a path ancestor.
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_1"))
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_10"), "smc10-observer")
}

func TestLookup_DescendantMatch_SML(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "SML_1[0].P", "sml-deep-observer"),
	})

	// An event at the list SML_1 matches the deep observer inside it.
	assertTopics(t, ix.Lookup("urn:sm:1", "SML_1"), "sml-deep-observer")
	assertTopics(t, ix.Lookup("urn:sm:1", "SML_1[0]"), "sml-deep-observer")
	// SML_1[1] is a sibling list element, not an ancestor.
	assertTopics(t, ix.Lookup("urn:sm:1", "SML_1[1]"))
}

func TestLookup_ExactMatchNotDuplicated(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "SMC_1", "container-observer"),
	})

	// Exact match must appear exactly once, not again via the descendant scan.
	assertTopics(t, ix.Lookup("urn:sm:1", "SMC_1"), "container-observer")
}

func TestAncestorPaths(t *testing.T) {
	tests := []struct {
		input string
		want  []string
	}{
		{"", []string{""}},
		{"P", []string{"P", ""}},
		{"SMC_1.P", []string{"SMC_1.P", "SMC_1", ""}},
		{"SML_1[0]", []string{"SML_1[0]", "SML_1", ""}},
		{"SML_1[0].P", []string{"SML_1[0].P", "SML_1[0]", "SML_1", ""}},
		{"SML_1[0][1]", []string{"SML_1[0][1]", "SML_1[0]", "SML_1", ""}},
		{"SML_1[0].SMC_1.P", []string{"SML_1[0].SMC_1.P", "SML_1[0].SMC_1", "SML_1[0]", "SML_1", ""}},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			got := ancestorPaths(tt.input)
			if len(got) != len(tt.want) {
				t.Fatalf("ancestorPaths(%q) = %v (len=%d), want %v (len=%d)", tt.input, got, len(got), tt.want, len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("ancestorPaths(%q)[%d] = %q, want %q", tt.input, i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestLookupSubmodel(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:1", "SMC_1.Prop_B", "t2"),
		mkElem("urn:sm:2", "Prop_C", "t3"),
	})

	assertTopics(t, ix.LookupSubmodel("urn:sm:1"), "t1", "t2")
	assertTopics(t, ix.LookupSubmodel("urn:sm:2"), "t3")
	assertTopics(t, ix.LookupSubmodel("urn:sm:missing"))
}

func TestSetSubmodel_ReplacesEntries(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:2", "Prop_B", "t2"),
	})

	// Replace sm:1's registrations: Prop_A drops out, Prop_New appears.
	ix.SetSubmodel("urn:sm:1", []scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_New", "t3"),
	})
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"))
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_New"), "t3")
	// Other submodels are untouched.
	assertTopics(t, ix.Lookup("urn:sm:2", "Prop_B"), "t2")

	// Empty set removes everything for the submodel (idempotent upsert).
	ix.SetSubmodel("urn:sm:1", nil)
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_New"))
	assertTopics(t, ix.LookupSubmodel("urn:sm:1"))
	if got := ix.Size(); got != 1 {
		t.Fatalf("Size = %d, want 1", got)
	}
}

func TestRemoveSubmodel(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:2", "Prop_B", "t2"),
	})

	ix.RemoveSubmodel("urn:sm:1")
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"))
	assertTopics(t, ix.Lookup("urn:sm:2", "Prop_B"), "t2")

	// Removing an unknown submodel is a no-op.
	ix.RemoveSubmodel("urn:sm:missing")
	if got := ix.Size(); got != 1 {
		t.Fatalf("Size = %d, want 1", got)
	}
}

// submodelWithBEE builds an ISubmodel containing one BasicEventElement whose
// observed reference points at observedPath and whose topic is topic.
func submodelWithBEE(submodelID, observedPath, topic string) aastypes.ISubmodel {
	keys := []aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesSubmodel, submodelID)}
	if observedPath != "" {
		keys = append(keys, aastypes.NewKey(aastypes.KeyTypesProperty, observedPath))
	}
	bee := newBEE(modelRef(keys...))
	bee.SetIDShort(strptr("Event_" + topic))
	bee.SetMessageTopic(strptr(topic))

	sm := aastypes.NewSubmodel(submodelID)
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})
	return sm
}

// submodelWithCrossBEE builds an ISubmodel identified by containingID with
// one BasicEventElement whose observed reference points at a *different*
// submodel (targetID) at observedPath -- a cross-submodel observation, the
// case the Index keys on the observed target, not on the BEE's own submodel.
func submodelWithCrossBEE(containingID, targetID, observedPath, topic string) aastypes.ISubmodel {
	keys := []aastypes.IKey{aastypes.NewKey(aastypes.KeyTypesSubmodel, targetID)}
	if observedPath != "" {
		keys = append(keys, aastypes.NewKey(aastypes.KeyTypesProperty, observedPath))
	}
	bee := newBEE(modelRef(keys...))
	bee.SetIDShort(strptr("Event_" + topic))
	bee.SetMessageTopic(strptr(topic))

	sm := aastypes.NewSubmodel(containingID)
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{bee})
	return sm
}

func TestApply_SmCreated_AddsRegistrations(t *testing.T) {
	ix := NewIndex()
	ix.Apply(&event.SubmodelEvent{
		Type:      event.SmCreated,
		Submodel:  submodelWithBEE("urn:sm:1", "Prop_A", "t1"),
		Timestamp: time.Now(),
	})
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"), "t1")
}

func TestApply_SmUpdated_RemovesDroppedBEE(t *testing.T) {
	ix := NewIndex()
	ix.Apply(&event.SubmodelEvent{
		Type:     event.SmCreated,
		Submodel: submodelWithBEE("urn:sm:1", "Prop_A", "t1"),
	})

	// The updated submodel no longer contains any BasicEventElement.
	sm := aastypes.NewSubmodel("urn:sm:1")
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(strptr("JustAProperty"))
	sm.SetSubmodelElements([]aastypes.ISubmodelElement{prop})

	ix.Apply(&event.SubmodelEvent{Type: event.SmUpdated, Submodel: sm})
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"))
	if got := ix.Size(); got != 0 {
		t.Fatalf("Size = %d, want 0", got)
	}
}

func TestApply_SmDeleted_RemovesSubmodel(t *testing.T) {
	ix := NewIndex()
	ix.Apply(&event.SubmodelEvent{
		Type:     event.SmCreated,
		Submodel: submodelWithBEE("urn:sm:1", "Prop_A", "t1"),
	})

	// Deletes carry an id-only synthesised submodel (see mongo mapping).
	ix.Apply(&event.SubmodelEvent{
		Type:     event.SmDeleted,
		Submodel: aastypes.NewSubmodel("urn:sm:1"),
	})
	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"))
}

func TestApply_IgnoresOtherEvents(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{mkElem("urn:sm:1", "Prop_A", "t1")})

	// Nil submodel must not panic and must not change the index.
	ix.Apply(&event.SubmodelEvent{Type: event.SmUpdated, Submodel: nil})
	// SME-level events are not applied (never emitted today).
	ix.Apply(&event.SubmodelEvent{Type: event.SmeDeleted, SubmodelID: "urn:sm:1"})
	// Non-submodel events are ignored.
	ix.Apply(&event.AasEvent{})
	ix.Apply(nil)

	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"), "t1")
}

func TestLookup_ReturnsCopy(t *testing.T) {
	ix := NewIndex()
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:1", "Prop_A", "t2"),
	})

	got := ix.Lookup("urn:sm:1", "Prop_A")
	got[0].MessageTopic = "mutated"

	assertTopics(t, ix.Lookup("urn:sm:1", "Prop_A"), "t1", "t2")
}

func TestIndex_ConcurrentAccess(t *testing.T) {
	ix := NewIndex()
	// Exercise the outside-the-lock notification path under concurrency: the
	// callback reads the index like the router's eviction target would.
	ix.SetOnTargetUnobserved(func(id string) { ix.HasSubmodel(id) })
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		smID := fmt.Sprintf("urn:sm:%d", i)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				ix.SetSubmodel(smID, []scanner.DiscoveredEventElement{
					mkElem(smID, "Prop", fmt.Sprintf("t%d", j)),
					aasElem(smID, "urn:aas:"+smID, "aas-t"),
				})
				if j%10 == 9 {
					ix.SetSubmodel(smID, nil)
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				ix.Lookup(smID, "Prop")
				ix.LookupSubmodel(smID)
				ix.LookupAAS("urn:aas:" + smID)
				ix.Size()
			}
		}()
	}
	wg.Wait()
}

func TestHasSubmodel(t *testing.T) {
	ix := indexWith(mkElem("urn:sm:1", "Prop_A", "t1"))
	if !ix.HasSubmodel("urn:sm:1") {
		t.Errorf("HasSubmodel(urn:sm:1) = false, want true")
	}
	if ix.HasSubmodel("urn:sm:other") {
		t.Errorf("HasSubmodel(urn:sm:other) = true, want false")
	}

	ix.SetSubmodel("urn:sm:1", nil)
	if ix.HasSubmodel("urn:sm:1") {
		t.Errorf("HasSubmodel after empty SetSubmodel = true, want false")
	}
}

// TestIsObservedSubmodel_CrossSubmodelOnly covers the exact case HasSubmodel
// gets wrong for snapshot-subscription purposes: a BEE declared in one submodel (A)
// observing a different submodel (B) that declares no BEE of its own.
// HasSubmodel(B) is false (B's own document was never scanned as containing
// anything), but B is still a real routing target and must count as observed.
func TestIsObservedSubmodel_CrossSubmodelOnly(t *testing.T) {
	reg := mkElem("urn:sm:A", "", "t1")
	reg.ObservedTargetID = "urn:sm:B" // A's BEE observes B, not itself
	ix := indexWith(reg)

	if ix.HasSubmodel("urn:sm:B") {
		t.Errorf("HasSubmodel(urn:sm:B) = true, want false (B's own document declares no BEE)")
	}
	if !ix.IsObservedSubmodel("urn:sm:B") {
		t.Errorf("IsObservedSubmodel(urn:sm:B) = false, want true (B is observed by A's BEE)")
	}
	if ix.IsObservedSubmodel("urn:sm:unrelated") {
		t.Errorf("IsObservedSubmodel(urn:sm:unrelated) = true, want false")
	}
}

func TestOnTargetUnobserved_SetSubmodelEmpty(t *testing.T) {
	ix := indexWith(mkElem("urn:sm:1", "Prop_A", "t1"))
	var unobserved []string
	ix.SetOnTargetUnobserved(func(id string) { unobserved = append(unobserved, id) })

	// Registrations remain -> no callback.
	ix.SetSubmodel("urn:sm:1", []scanner.DiscoveredEventElement{mkElem("urn:sm:1", "Prop_B", "t2")})
	if len(unobserved) != 0 {
		t.Fatalf("callback fired %v although registrations remain", unobserved)
	}

	// Last registration disappears -> callback.
	ix.SetSubmodel("urn:sm:1", nil)
	if len(unobserved) != 1 || unobserved[0] != "urn:sm:1" {
		t.Fatalf("unobserved = %v, want [urn:sm:1]", unobserved)
	}

	// Submodel that never had registrations -> no callback.
	ix.SetSubmodel("urn:sm:never", nil)
	if len(unobserved) != 1 {
		t.Fatalf("callback fired for never-registered submodel: %v", unobserved)
	}
}

func TestOnTargetUnobserved_RemoveSubmodel(t *testing.T) {
	ix := indexWith(mkElem("urn:sm:1", "Prop_A", "t1"))
	var unobserved []string
	ix.SetOnTargetUnobserved(func(id string) { unobserved = append(unobserved, id) })

	ix.RemoveSubmodel("urn:sm:missing")
	if len(unobserved) != 0 {
		t.Fatalf("callback fired for missing submodel: %v", unobserved)
	}

	ix.RemoveSubmodel("urn:sm:1")
	if len(unobserved) != 1 || unobserved[0] != "urn:sm:1" {
		t.Fatalf("unobserved = %v, want [urn:sm:1]", unobserved)
	}
}

func TestOnTargetUnobserved_ReplaceAll(t *testing.T) {
	ix := indexWith(
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:2", "Prop_B", "t2"),
	)
	var unobserved []string
	ix.SetOnTargetUnobserved(func(id string) { unobserved = append(unobserved, id) })

	// urn:sm:1 stays, urn:sm:2 disappears, urn:sm:3 is new.
	ix.ReplaceAll([]scanner.DiscoveredEventElement{
		mkElem("urn:sm:1", "Prop_A", "t1"),
		mkElem("urn:sm:3", "Prop_C", "t3"),
	})
	if len(unobserved) != 1 || unobserved[0] != "urn:sm:2" {
		t.Fatalf("unobserved = %v, want [urn:sm:2]", unobserved)
	}
}

// crossElem builds a registration whose BEE lives in containingSubmodelID but
// observes a different target -- the cross-submodel case the index matches
// by keying on the observed target rather than the containing submodel.
func crossElem(containingSubmodelID, targetID, observedPath, topic string) scanner.DiscoveredEventElement {
	e := mkElem(containingSubmodelID, observedPath, topic)
	e.ObservedTargetID = targetID
	return e
}

func TestLookup_CrossSubmodelMatch(t *testing.T) {
	ix := indexWith(
		// BEE lives in A, observes B.
		crossElem("urn:sm:A", "urn:sm:B", "Prop", "cross-observer"),
	)

	assertTopics(t, ix.Lookup("urn:sm:B", "Prop"), "cross-observer")
	assertTopics(t, ix.LookupSubmodel("urn:sm:B"), "cross-observer")
	// The containing submodel A is not itself observed by anything.
	assertTopics(t, ix.Lookup("urn:sm:A", "Prop"))
	assertTopics(t, ix.LookupSubmodel("urn:sm:A"))
	// But A's document was still scanned.
	if !ix.HasSubmodel("urn:sm:A") {
		t.Errorf("HasSubmodel(urn:sm:A) = false, want true (A's document was scanned)")
	}
}

func TestSetSubmodel_CrossSubmodel_IsolationOnRemoval(t *testing.T) {
	ix := indexWith(
		// A and C both contribute a registration targeting B.
		crossElem("urn:sm:A", "urn:sm:B", "Prop", "from-A"),
		crossElem("urn:sm:C", "urn:sm:B", "Prop", "from-C"),
	)
	assertTopics(t, ix.Lookup("urn:sm:B", "Prop"), "from-A", "from-C")

	// Re-scanning/removing A must not blind-delete C's entry under the same
	// (ObservedTargetID, ObservedIDShortPath) key.
	ix.SetSubmodel("urn:sm:A", nil)
	assertTopics(t, ix.Lookup("urn:sm:B", "Prop"), "from-C")

	ix.RemoveSubmodel("urn:sm:C")
	assertTopics(t, ix.Lookup("urn:sm:B", "Prop"))
}

func TestSetSubmodel_CrossSubmodel_IdempotentRescan(t *testing.T) {
	ix := indexWith(
		crossElem("urn:sm:A", "urn:sm:B", "Prop", "from-A-v1"),
		crossElem("urn:sm:C", "urn:sm:B", "Prop", "from-C"),
	)

	// A's document is re-scanned: its B-targeted entry is replaced, not
	// duplicated; C's entry is untouched.
	ix.SetSubmodel("urn:sm:A", []scanner.DiscoveredEventElement{
		crossElem("urn:sm:A", "urn:sm:B", "Prop", "from-A-v2"),
	})
	assertTopics(t, ix.Lookup("urn:sm:B", "Prop"), "from-A-v2", "from-C")
}

func TestIndex_UnroutableKind_BookkeptButNeverMatched(t *testing.T) {
	unroutable := crossElem("urn:sm:A", "urn:sm:B", "", "unroutable-observer")
	unroutable.ObservedKind = "AssetAdministrationShell"
	malformed := mkElem("urn:sm:A", "", "malformed-observer")
	malformed.ObservedKind = ""
	malformed.ObservedTargetID = ""

	ix := indexWith(unroutable, malformed)

	// Neither is matchable via the submodel-target lookups (the AAS-kind one
	// is matchable via LookupAAS only -- see the LookupAAS tests).
	assertTopics(t, ix.LookupSubmodel("urn:sm:B"))
	assertTopics(t, ix.Lookup("urn:sm:B", ""))
	assertTopics(t, ix.LookupSubmodel(""))

	// But A's document was scanned (bookkeeping unaffected).
	if !ix.HasSubmodel("urn:sm:A") {
		t.Errorf("HasSubmodel(urn:sm:A) = false, want true")
	}
	if got := ix.Size(); got != 2 {
		t.Fatalf("Size = %d, want 2 (both discovered, neither matchable)", got)
	}

	// Removing A clears bookkeeping without any entries cleanup needed.
	ix.RemoveSubmodel("urn:sm:A")
	if ix.HasSubmodel("urn:sm:A") {
		t.Errorf("HasSubmodel(urn:sm:A) after removal = true, want false")
	}
	if got := ix.Size(); got != 0 {
		t.Fatalf("Size after removal = %d, want 0", got)
	}
}

func TestLookup_SegmentBoundarySurvivesCrossSubmodelTargeting(t *testing.T) {
	ix := indexWith(
		// BEE in A observes B's "SMC_10.P" -- must not match a "SMC_1" query,
		// and must be reachable via byTargetID (keyed on B, not A).
		crossElem("urn:sm:A", "urn:sm:B", "SMC_10.P", "smc10-observer"),
	)

	assertTopics(t, ix.Lookup("urn:sm:B", "SMC_1"))
	assertTopics(t, ix.Lookup("urn:sm:B", "SMC_10"), "smc10-observer")
	// Querying the containing submodel A (not the real target) must not
	// accidentally match via a byTargetID keyed on SubmodelID.
	assertTopics(t, ix.Lookup("urn:sm:A", "SMC_10"))
}

func TestSize_CountsRoutableAndUnroutable(t *testing.T) {
	routable := mkElem("urn:sm:1", "Prop_A", "t1")
	unroutable := crossElem("urn:sm:1", "urn:aas:1", "", "unroutable")
	unroutable.ObservedKind = "AssetAdministrationShell"

	ix := indexWith(routable, unroutable)
	if got := ix.Size(); got != 2 {
		t.Fatalf("Size = %d, want 2 (routable + unroutable)", got)
	}
}

// aasElem builds a registration whose BEE lives in containingSubmodelID but
// observes the AAS identified by aasID -- the AAS-level observation case
// (ObservedKind "AssetAdministrationShell", always an empty observed path).
func aasElem(containingSubmodelID, aasID, topic string) scanner.DiscoveredEventElement {
	e := mkElem(containingSubmodelID, "", topic)
	e.ObservedTargetID = aasID
	e.ObservedKind = "AssetAdministrationShell"
	return e
}

func TestIndex_LookupAAS_MatchesAasKindRegistration(t *testing.T) {
	ix := indexWith(aasElem("urn:sm:A", "urn:aas:1", "aas-observer"))

	assertTopics(t, ix.LookupAAS("urn:aas:1"), "aas-observer")
	// The containing submodel's document was still scanned and bookkept.
	if !ix.HasSubmodel("urn:sm:A") {
		t.Errorf("HasSubmodel(urn:sm:A) = false, want true (A's document was scanned)")
	}
}

func TestIndex_LookupAAS_NoMatchForWrongID(t *testing.T) {
	ix := indexWith(aasElem("urn:sm:A", "urn:aas:1", "aas-observer"))

	assertTopics(t, ix.LookupAAS("urn:aas:other"))
	// The AAS-kind registration must not leak into the submodel-target
	// lookups under either the AAS id or the containing submodel id.
	assertTopics(t, ix.LookupSubmodel("urn:aas:1"))
	assertTopics(t, ix.Lookup("urn:aas:1", ""))
	assertTopics(t, ix.LookupSubmodel("urn:sm:A"))
}

// TestIndex_AasKindDoesNotCollideWithSubmodelKind is the load-bearing
// regression for the separate aasEntries map: an AAS id and a submodel id are
// opaque strings in the same namespace, so an AAS-kind registration and a
// whole-submodel registration sharing the same ObservedTargetID string must
// not collide -- each lookup sees only its own kind.
func TestIndex_AasKindDoesNotCollideWithSubmodelKind(t *testing.T) {
	ix := indexWith(
		aasElem("urn:sm:A", "urn:shared:1", "aas-observer"),
		crossElem("urn:sm:B", "urn:shared:1", "", "submodel-observer"),
	)

	assertTopics(t, ix.LookupAAS("urn:shared:1"), "aas-observer")
	assertTopics(t, ix.LookupSubmodel("urn:shared:1"), "submodel-observer")
	assertTopics(t, ix.Lookup("urn:shared:1", ""), "submodel-observer")
}

func TestIndex_RemoveSubmodel_ClearsAasEntries(t *testing.T) {
	ix := indexWith(
		aasElem("urn:sm:A", "urn:aas:1", "from-A"),
		aasElem("urn:sm:C", "urn:aas:1", "from-C"),
	)
	assertTopics(t, ix.LookupAAS("urn:aas:1"), "from-A", "from-C")

	// Removing A must not blind-delete C's registration of the same AAS.
	ix.RemoveSubmodel("urn:sm:A")
	assertTopics(t, ix.LookupAAS("urn:aas:1"), "from-C")

	ix.RemoveSubmodel("urn:sm:C")
	assertTopics(t, ix.LookupAAS("urn:aas:1"))

	// A re-scan replaces the AAS-kind entry, not duplicates it; an empty
	// SetSubmodel removes it.
	ix.SetSubmodel("urn:sm:A", []scanner.DiscoveredEventElement{
		aasElem("urn:sm:A", "urn:aas:1", "from-A-v2"),
	})
	assertTopics(t, ix.LookupAAS("urn:aas:1"), "from-A-v2")
	ix.SetSubmodel("urn:sm:A", nil)
	assertTopics(t, ix.LookupAAS("urn:aas:1"))
}

func TestIndex_Size_IncludesAasKindRegistrations(t *testing.T) {
	ix := indexWith(
		mkElem("urn:sm:1", "Prop_A", "t1"),
		aasElem("urn:sm:1", "urn:aas:1", "aas-observer"),
	)
	if got := ix.Size(); got != 2 {
		t.Fatalf("Size = %d, want 2 (submodel-kind + AAS-kind)", got)
	}
}

// cdElem builds a registration whose BEE lives in containingSubmodelID but
// observes the ConceptDescription identified by cdID -- the
// ConceptDescription-level observation case (ObservedKind
// "ConceptDescription", always an empty observed path).
func cdElem(containingSubmodelID, cdID, topic string) scanner.DiscoveredEventElement {
	e := mkElem(containingSubmodelID, "", topic)
	e.ObservedTargetID = cdID
	e.ObservedKind = "ConceptDescription"
	return e
}

func TestIndex_LookupConceptDescription_MatchesCdKindRegistration(t *testing.T) {
	ix := indexWith(cdElem("urn:sm:A", "urn:cd:1", "cd-observer"))

	assertTopics(t, ix.LookupConceptDescription("urn:cd:1"), "cd-observer")
	// The containing submodel's document was still scanned and bookkept.
	if !ix.HasSubmodel("urn:sm:A") {
		t.Errorf("HasSubmodel(urn:sm:A) = false, want true (A's document was scanned)")
	}
}

func TestIndex_LookupConceptDescription_NoMatchForWrongID(t *testing.T) {
	ix := indexWith(cdElem("urn:sm:A", "urn:cd:1", "cd-observer"))

	assertTopics(t, ix.LookupConceptDescription("urn:cd:other"))
	// The ConceptDescription-kind registration must not leak into the
	// submodel-target or AAS-kind lookups under either id.
	assertTopics(t, ix.LookupSubmodel("urn:cd:1"))
	assertTopics(t, ix.Lookup("urn:cd:1", ""))
	assertTopics(t, ix.LookupAAS("urn:cd:1"))
	assertTopics(t, ix.LookupSubmodel("urn:sm:A"))
}

// TestIndex_CdKindDoesNotCollideWithSubmodelOrAasKind is the load-bearing
// regression for the separate cdEntries map: a ConceptDescription id, an AAS
// id, and a submodel id are all opaque strings in the same namespace, so a
// ConceptDescription-kind registration sharing the same ObservedTargetID
// string with an AAS-kind and a Submodel-kind registration must not collide
// -- each lookup sees only its own kind.
func TestIndex_CdKindDoesNotCollideWithSubmodelOrAasKind(t *testing.T) {
	ix := indexWith(
		cdElem("urn:sm:A", "urn:shared:1", "cd-observer"),
		aasElem("urn:sm:B", "urn:shared:1", "aas-observer"),
		crossElem("urn:sm:C", "urn:shared:1", "", "submodel-observer"),
	)

	assertTopics(t, ix.LookupConceptDescription("urn:shared:1"), "cd-observer")
	assertTopics(t, ix.LookupAAS("urn:shared:1"), "aas-observer")
	assertTopics(t, ix.LookupSubmodel("urn:shared:1"), "submodel-observer")
	assertTopics(t, ix.Lookup("urn:shared:1", ""), "submodel-observer")
}

func TestIndex_RemoveSubmodel_ClearsCdEntries(t *testing.T) {
	ix := indexWith(
		cdElem("urn:sm:A", "urn:cd:1", "from-A"),
		cdElem("urn:sm:C", "urn:cd:1", "from-C"),
	)
	assertTopics(t, ix.LookupConceptDescription("urn:cd:1"), "from-A", "from-C")

	// Removing A must not blind-delete C's registration of the same CD.
	ix.RemoveSubmodel("urn:sm:A")
	assertTopics(t, ix.LookupConceptDescription("urn:cd:1"), "from-C")

	ix.RemoveSubmodel("urn:sm:C")
	assertTopics(t, ix.LookupConceptDescription("urn:cd:1"))

	// A re-scan replaces the CD-kind entry, not duplicates it; an empty
	// SetSubmodel removes it.
	ix.SetSubmodel("urn:sm:A", []scanner.DiscoveredEventElement{
		cdElem("urn:sm:A", "urn:cd:1", "from-A-v2"),
	})
	assertTopics(t, ix.LookupConceptDescription("urn:cd:1"), "from-A-v2")
	ix.SetSubmodel("urn:sm:A", nil)
	assertTopics(t, ix.LookupConceptDescription("urn:cd:1"))
}

func TestIndex_Size_IncludesCdKindRegistrations(t *testing.T) {
	ix := indexWith(
		mkElem("urn:sm:1", "Prop_A", "t1"),
		cdElem("urn:sm:1", "urn:cd:1", "cd-observer"),
	)
	if got := ix.Size(); got != 2 {
		t.Fatalf("Size = %d, want 2 (submodel-kind + CD-kind)", got)
	}
}
