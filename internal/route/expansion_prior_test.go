package route

import (
	"reflect"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// These tests pin SME expansion against the PriorSubmodel a PostgreSQL
// submodel update carries (#264, walkthrough B3-F32). Without it the first
// such update after a start had no snapshot to diff against and went out as
// SM_UPDATED alone: no observer learned which elements changed, while
// MongoDB reports the same change as element events plus SM_UPDATED.

func smUpdatedWithPrior(prior, post aastypes.ISubmodel) *event.SubmodelEvent {
	return &event.SubmodelEvent{Type: event.SmUpdated, Submodel: post, PriorSubmodel: prior, Timestamp: time.Now()}
}

// No snapshot held (fresh start): the prior state alone breaks the update
// down. Only the changed element is delivered; the observer of the untouched
// element gets nothing.
func TestSMEExpansion_PriorWithoutSnapshotDeliversOnlyTheChange(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "submodel-observer"),
		mkElem("urn:sm:1", "Prop_A", "untouched-observer"),
		mkElem("urn:sm:1", "Prop_B", "b-observer"),
	)}
	out := routeDests(t, r, smUpdatedWithPrior(
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old"),
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"),
	))
	// Parent registration first at equal change path (ordering.go).
	want := []string{"submodel-observer:SME_UPDATED:Prop_B", "b-observer:SME_UPDATED:Prop_B"}
	if got := delivered(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// Without the prior state the same first update stays submodel-level: this
// is the behaviour the prior state removes, and what MongoDB without
// pre-images and every source on a non-replica read still get.
func TestSMEExpansion_NoPriorNoSnapshotStaysSubmodelLevel(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "untouched-observer"),
	)}
	out := routeDests(t, r, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new")))
	if got, want := delivered(out), []string{"untouched-observer:SM_UPDATED"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// A change outside the elements goes out after the element events here too.
func TestSMEExpansion_PriorMixedUpdate(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	out := routeDests(t, r, smUpdatedWithPrior(
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old"),
		withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"), "changed"),
	))
	want := []string{"submodel-observer:SME_UPDATED:Prop_B", "submodel-observer:SM_UPDATED"}
	if got := delivered(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// The prior state is exact and wins over a snapshot that missed a change:
// only what this commit changed is reported.
func TestSMEExpansion_PriorWinsOverStaleSnapshot(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	routeAll(t, r, smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "stale")))
	out := routeDests(t, r, smUpdatedWithPrior(
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "current"),
		smWithTwoProperties("urn:sm:1", "Prop_A", "changed", "Prop_B", "current"),
	))
	if got, want := delivered(out), []string{"submodel-observer:SME_UPDATED:Prop_A"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// A deleted element's PriorElement comes from the prior state, so the delete
// keeps its type and semanticId with no snapshot held.
func TestSMEExpansion_PriorSuppliesDeletedElement(t *testing.T) {
	var d snapshotDiffer
	x := d.expand(smUpdatedWithPrior(
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b"),
		submodelOf("urn:sm:1", propertyNamed("Prop_A", "a")),
	), "urn:sm:1", true)
	if x == nil || len(x.elements) != 1 {
		t.Fatalf("expand = %+v, want one event", x)
	}
	e := x.elements[0]
	prior, ok := e.PriorElement.(aastypes.IProperty)
	if e.Type != event.SmeDeleted || e.ElementIDShortPath != "Prop_B" || !ok || *prior.Value() != "b" {
		t.Fatalf("event = %+v, want SmeDeleted of Prop_B with the prior Prop_B=b", e)
	}
}

// The expansion stores the update's state: a later update without a prior
// state diffs against it.
func TestSMEExpansion_PriorExpansionStoresSnapshot(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	routeAll(t, r, smUpdatedWithPrior(
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old"),
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"),
	))
	out := routeDests(t, r, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "x", "Prop_B", "new")))
	if got, want := delivered(out), []string{"submodel-observer:SME_UPDATED:Prop_A"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// A prior state equal to the update (no-op write) is the PostgreSQL S7 case:
// it stays one submodel-level SM_UPDATED.
func TestSMEExpansion_PriorNoOpStaysSubmodelLevel(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	sm := smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")
	out := routeDests(t, r, smUpdatedWithPrior(sm, smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")))
	if got, want := delivered(out), []string{"submodel-observer:SM_UPDATED"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// An unkeyable prior state is ignored in favour of the held snapshot.
func TestSMEExpansion_UnkeyablePriorFallsBackToSnapshot(t *testing.T) {
	d := seeded(t) // Prop_A=a, Prop_B=b
	anon := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	x := d.expand(smUpdatedWithPrior(
		submodelOf("urn:sm:1", propertyNamed("Prop_A", "zzz"), anon),
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"),
	), "urn:sm:1", true)
	if x == nil || len(x.elements) != 1 || x.elements[0].ElementIDShortPath != "Prop_B" {
		t.Fatalf("expand = %+v, want only Prop_B (diffed against the snapshot)", x)
	}
}

// An unobserved submodel is not diffed against its prior state: it routes
// nothing either way, and its SmUpdated must stay one event for the
// registration-gap check.
func TestSMEExpansion_PriorIgnoredForUnobservedSubmodel(t *testing.T) {
	var d snapshotDiffer
	ev := smUpdatedWithPrior(
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old"),
		smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"),
	)
	if x := d.expand(ev, "urn:sm:1", false); x != nil {
		t.Fatalf("expand without usePrior = %+v, want nil", x)
	}
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:other", "", "other-observer"))}
	if out := routeDests(t, r, ev); len(out) != 0 {
		t.Fatalf("unobserved submodel delivered %v, want nothing", delivered(out))
	}
	if r.snapshots.has("urn:sm:1") {
		t.Fatal("unobserved submodel left a snapshot")
	}
}
