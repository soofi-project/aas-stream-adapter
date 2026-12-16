package route

import (
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/smdiff"
)

// These tests pin snapshotDiffer on its own: what it remembers, what it
// forgets, and which per-element events an SmUpdated expands into.

// expandOf returns the element events and the current snapshot of
// d.expand, nil and nil when it declined.
func expandOf(d *snapshotDiffer, sme *event.SubmodelEvent, submodelID string) ([]*event.SubmodelEvent, *smdiff.Snapshot) {
	x := d.expand(sme, submodelID, true)
	if x == nil {
		return nil, nil
	}
	return x.elements, x.curr
}

func smCreatedOf(sm aastypes.ISubmodel) *event.SubmodelEvent {
	return &event.SubmodelEvent{Type: event.SmCreated, Submodel: sm, Timestamp: time.Now()}
}

func smUpdatedOf(sm aastypes.ISubmodel) *event.SubmodelEvent {
	return &event.SubmodelEvent{Type: event.SmUpdated, Submodel: sm, Timestamp: time.Now()}
}

func propertyNamed(idShort, value string) aastypes.ISubmodelElement {
	p := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	p.SetIDShort(strptr(idShort))
	p.SetValue(&value)
	return p
}

func submodelOf(id string, elems ...aastypes.ISubmodelElement) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel(id)
	sm.SetSubmodelElements(elems)
	return sm
}

// seeded returns a differ that holds a snapshot of urn:sm:1 with Prop_A=a and
// Prop_B=b.
func seeded(t *testing.T) *snapshotDiffer {
	t.Helper()
	d := &snapshotDiffer{}
	d.observe(smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")), "urn:sm:1", true)
	if !d.has("urn:sm:1") {
		t.Fatal("SmCreated of a subscribed submodel did not store a snapshot")
	}
	return d
}

func TestSnapshotDiffer_ZeroValueHoldsNothing(t *testing.T) {
	var d snapshotDiffer
	if d.has("urn:sm:1") {
		t.Fatal("zero value holds a snapshot")
	}
	d.evict("urn:sm:1") // must not panic
	evs, curr := expandOf(&d, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "x", "Prop_B", "b")), "urn:sm:1")
	if evs != nil || curr != nil {
		t.Fatalf("expand without snapshot = %v, %v; want nil, nil", evs, curr)
	}
}

// Only subscribed submodels are remembered, and a snapshot of a submodel that
// lost its subscription is dropped on its next event.
func TestSnapshotDiffer_ObserveKeepsOnlySubscribed(t *testing.T) {
	d := &snapshotDiffer{}
	d.observe(smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")), "urn:sm:1", false)
	if d.has("urn:sm:1") {
		t.Fatal("unsubscribed submodel was stored")
	}

	d = seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_A", Element: propertyNamed("Prop_A", "x")}, "urn:sm:1", false)
	if d.has("urn:sm:1") {
		t.Fatal("snapshot of a meanwhile unsubscribed submodel was kept")
	}
}

func TestSnapshotDiffer_DeleteEvicts(t *testing.T) {
	d := seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmDeleted, Submodel: aastypes.NewSubmodel("urn:sm:1")}, "urn:sm:1", true)
	if d.has("urn:sm:1") {
		t.Fatal("SmDeleted kept the snapshot")
	}
}

// A changed element expands into an SmeUpdated carrying the current element.
// expand leaves the held snapshot alone: the caller decides to store.
func TestSnapshotDiffer_ExpandChangedElement(t *testing.T) {
	d := seeded(t)
	upd := smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "changed"))

	evs, curr := expandOf(d, upd, "urn:sm:1")
	if len(evs) != 1 || curr == nil {
		t.Fatalf("expand = %d events, snapshot %v; want 1 event and the current snapshot", len(evs), curr)
	}
	e := evs[0]
	if e.Type != event.SmeUpdated || e.ElementIDShortPath != "Prop_B" || e.SubmodelID != "urn:sm:1" || e.Element == nil || !e.Timestamp.Equal(upd.Timestamp) {
		t.Fatalf("event = %+v, want SmeUpdated of Prop_B with its element and the update's timestamp", e)
	}

	again, _ := expandOf(d, upd, "urn:sm:1")
	if len(again) != 1 {
		t.Fatalf("second expand = %d events, want 1: expand must not store", len(again))
	}
	d.store("urn:sm:1", curr)
	if after, _ := expandOf(d, upd, "urn:sm:1"); after != nil {
		t.Fatalf("expand after storing = %v, want nil (nothing changed)", after)
	}
}

// A removed element expands into an SmeDeleted whose PriorElement is the
// snapshot's copy, so the delete keeps its type and semanticId.
func TestSnapshotDiffer_ExpandRemovedElement(t *testing.T) {
	d := seeded(t)
	evs, _ := expandOf(d, smUpdatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"))), "urn:sm:1")
	if len(evs) != 1 {
		t.Fatalf("expand = %d events, want 1", len(evs))
	}
	e := evs[0]
	if e.Type != event.SmeDeleted || e.ElementIDShortPath != "Prop_B" || e.Element != nil {
		t.Fatalf("event = %+v, want SmeDeleted of Prop_B without element", e)
	}
	prior, ok := e.PriorElement.(aastypes.IProperty)
	if !ok || prior.Value() == nil || *prior.Value() != "b" {
		t.Fatalf("PriorElement = %#v, want the snapshot's Prop_B with value b", e.PriorElement)
	}
}

// Several changes expand into one event each.
func TestSnapshotDiffer_ExpandSeveralChanges(t *testing.T) {
	d := seeded(t)
	evs, _ := expandOf(d, smUpdatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "x"))), "urn:sm:1")
	got := map[string]event.SubmodelEventType{}
	for _, e := range evs {
		got[e.ElementIDShortPath] = e.Type
	}
	if len(got) != 2 || got["Prop_A"] != event.SmeUpdated || got["Prop_B"] != event.SmeDeleted {
		t.Fatalf("expanded %v, want Prop_A updated and Prop_B deleted", got)
	}
}

func TestSnapshotDiffer_ExpandNothingChanged(t *testing.T) {
	d := seeded(t)
	evs, curr := expandOf(d, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")), "urn:sm:1")
	if evs != nil || curr != nil {
		t.Fatalf("expand of an unchanged submodel = %v, %v; want nil, nil", evs, curr)
	}
}

// A submodel whose elements cannot be keyed (here: an element without
// idShort) is not snapshotted: observe evicts the held snapshot rather than
// keep a stale one, and expand declines, so the update is routed at
// submodel level instead of silently dropping the unkeyable element's change.
func TestSnapshotDiffer_UnkeyableSubmodelIsNotSnapshotted(t *testing.T) {
	anon := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	unkeyable := submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"), anon)

	d := seeded(t)
	if evs, curr := expandOf(d, smUpdatedOf(unkeyable), "urn:sm:1"); evs != nil || curr != nil {
		t.Fatalf("expand of an unkeyable submodel = %v, %v; want nil, nil", evs, curr)
	}
	d.observe(smUpdatedOf(unkeyable), "urn:sm:1", true)
	if d.has("urn:sm:1") {
		t.Fatal("observe kept a snapshot although the update could not be snapshotted")
	}
}

// A native top-level element event patches the snapshot, so a later SmUpdated
// does not re-report it.
func TestSnapshotDiffer_PatchTopLevelUpdate(t *testing.T) {
	d := seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_B", Element: propertyNamed("Prop_B", "new")}, "urn:sm:1", true)
	evs, _ := expandOf(d, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new")), "urn:sm:1")
	if evs != nil {
		t.Fatalf("expand after patch = %v, want nil: the patched change must not be re-reported", evs)
	}
}

func TestSnapshotDiffer_PatchTopLevelDelete(t *testing.T) {
	d := seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmeDeleted, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_B"}, "urn:sm:1", true)
	evs, _ := expandOf(d, smUpdatedOf(submodelOf("urn:sm:1", propertyNamed("Prop_A", "a"))), "urn:sm:1")
	if evs != nil {
		t.Fatalf("expand after patched delete = %v, want nil", evs)
	}
}

// Paths the snapshot cannot address (a parent it does not hold, a list
// position, no idShort path syntax), and element events without an element,
// drop the whole snapshot instead of leaving it stale.
func TestSnapshotDiffer_PatchEvictsWhatItCannotAddress(t *testing.T) {
	cases := map[string]*event.SubmodelEvent{
		"parent not held":   {Type: event.SmeUpdated, ElementIDShortPath: "SMC_1.Prop_X", Element: propertyNamed("Prop_X", "x")},
		"nested slash path": {Type: event.SmeUpdated, ElementIDShortPath: "SMC_1/Prop_X", Element: propertyNamed("Prop_X", "x")},
		"list index":        {Type: event.SmeUpdated, ElementIDShortPath: "SML_1[0]", Element: propertyNamed("Prop_X", "x")},
		"missing element":   {Type: event.SmeUpdated, ElementIDShortPath: "Prop_B"},
	}
	for name, ev := range cases {
		t.Run(name, func(t *testing.T) {
			d := seeded(t)
			ev.SubmodelID = "urn:sm:1"
			d.observe(ev, "urn:sm:1", true)
			if d.has("urn:sm:1") {
				t.Fatal("snapshot kept, want evicted")
			}
		})
	}
}

// A patch never creates a snapshot, and an element event without path
// changes nothing.
func TestSnapshotDiffer_PatchNeverCreatesAndIgnoresEmptyPath(t *testing.T) {
	d := &snapshotDiffer{}
	d.observe(&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_A", Element: propertyNamed("Prop_A", "x")}, "urn:sm:1", true)
	if d.has("urn:sm:1") {
		t.Fatal("an element event created a snapshot")
	}

	d = seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", Element: propertyNamed("Prop_A", "x")}, "urn:sm:1", true)
	if !d.has("urn:sm:1") {
		t.Fatal("an element event without path dropped the snapshot")
	}
	if evs, _ := expandOf(d, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")), "urn:sm:1"); evs != nil {
		t.Fatalf("an element event without path changed the snapshot: %v", evs)
	}
}

// An SmCreated or SmUpdated without submodel content leaves the snapshot
// as it is.
func TestSnapshotDiffer_SubmodelEventWithoutContentKeepsSnapshot(t *testing.T) {
	d := seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmUpdated}, "urn:sm:1", true)
	if !d.has("urn:sm:1") {
		t.Fatal("SmUpdated without submodel dropped the snapshot")
	}
	if evs, _ := expandOf(d, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")), "urn:sm:1"); evs != nil {
		t.Fatalf("SmUpdated without submodel changed the snapshot: %v", evs)
	}
}

// smWithAB is urn:sm:1 holding the collection SMC_1 with the
// properties A=a and B=b.
func smWithAB(a, b string) aastypes.ISubmodel {
	return submodelOf("urn:sm:1", buildSMC("SMC_1", propertyNamed("A", a), propertyNamed("B", b)))
}

// A nested native element event patches the snapshot in place instead of
// evicting it, so a later SmUpdated still expands, and does not re-report
// the patched change (#333).
func TestSnapshotDiffer_PatchNestedPath(t *testing.T) {
	d := &snapshotDiffer{}
	d.observe(smCreatedOf(smWithAB("a", "b")), "urn:sm:1", true)
	d.observe(&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "SMC_1.A", Element: propertyNamed("A", "a2")}, "urn:sm:1", true)
	if !d.has("urn:sm:1") {
		t.Fatal("a nested element event evicted the snapshot")
	}
	evs, _ := expandOf(d, smUpdatedOf(smWithAB("a2", "b2")), "urn:sm:1")
	if len(evs) != 1 || evs[0].ElementIDShortPath != "SMC_1.B" {
		t.Fatalf("expand after nested patch = %v, want only SMC_1.B", evs)
	}
	d.observe(&event.SubmodelEvent{Type: event.SmeDeleted, SubmodelID: "urn:sm:1", ElementIDShortPath: "SMC_1.B"}, "urn:sm:1", true)
	evs, _ = expandOf(d, smUpdatedOf(submodelOf("urn:sm:1", buildSMC("SMC_1", propertyNamed("A", "a2")))), "urn:sm:1")
	if evs != nil {
		t.Fatalf("expand after nested delete patch = %v, want nil", evs)
	}
}

// Expansion reports a nested change at the changed element, typed with its
// ancestors; a nested delete carries the deleted element's prior image.
func TestSnapshotDiffer_ExpandNestedChanges(t *testing.T) {
	d := &snapshotDiffer{}
	d.observe(smCreatedOf(smWithAB("a", "b")), "urn:sm:1", true)
	evs, _ := expandOf(d, smUpdatedOf(submodelOf("urn:sm:1", buildSMC("SMC_1", propertyNamed("A", "a2")))), "urn:sm:1")
	if len(evs) != 2 {
		t.Fatalf("expand = %v, want SMC_1.B deleted and SMC_1.A updated", evs)
	}
	del, upd := evs[0], evs[1]
	if del.Type != event.SmeDeleted || del.ElementIDShortPath != "SMC_1.B" || del.PriorElement == nil || *del.PriorElement.IDShort() != "B" {
		t.Errorf("delete = %+v, want SMC_1.B with its prior element", del)
	}
	if upd.Type != event.SmeUpdated || upd.ElementIDShortPath != "SMC_1.A" || upd.Element == nil || *upd.Element.IDShort() != "A" {
		t.Errorf("update = %+v, want SMC_1.A with the property", upd)
	}
	for _, e := range evs {
		if len(e.AncestorKeyTypes) != 1 || e.AncestorKeyTypes[0] != "SubmodelElementCollection" {
			t.Errorf("%s: AncestorKeyTypes = %v, want [SubmodelElementCollection]", e.ElementIDShortPath, e.AncestorKeyTypes)
		}
	}
}
