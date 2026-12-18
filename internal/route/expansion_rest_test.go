package route

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// These tests pin SME expansion of an update that changes the submodel
// outside its elements: the element events go
// out first, then the SmUpdated itself, exactly as the MongoDB pre-image diff
// emits the same change. Previously the non-element part of a mixed update
// was dropped.

func withDescription(sm aastypes.ISubmodel, text string) aastypes.ISubmodel {
	sm.SetDescription([]aastypes.ILangStringTextType{aastypes.NewLangStringTextType("en", text)})
	return sm
}

// delivered renders a fan-out as "topic:CHANGE_TYPE[:path]" in emission
// order. path is the element path of an SME-level event as routed.
func delivered(out []mirror.RoutedEvent) []string {
	s := make([]string, 0, len(out))
	for _, o := range out {
		line := o.Topic + ":" + o.Event.ChangeType()
		if sme, ok := o.Event.(*event.SubmodelEvent); ok && sme.ElementIDShortPath != "" {
			line += ":" + sme.ElementIDShortPath
		}
		s = append(s, line)
	}
	return s
}

// A whole-submodel observer receives the element change and, after it, the
// submodel-level change; previously only the element change arrived.
func TestSMEExpansion_MixedUpdateEmitsTrailingSmUpdated(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	routeAll(t, r, smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old")))
	out := routeDests(t, r, smUpdatedOf(withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"), "changed")))
	want := []string{"submodel-observer:SME_UPDATED:Prop_B", "submodel-observer:SM_UPDATED"}
	if got := delivered(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// The trailing SmUpdated is the submodel's own change: the diff shows which
// elements changed, and they have their own events, so it reaches only the
// observers of the whole submodel, not those of the unchanged Prop_A or of
// Prop_B (before element granularity, it fanned out to every element observer).
// MongoDB's trailing SmUpdated is routed the same way, since its element events
// patch the snapshot first.
func TestSMEExpansion_MixedUpdateTrailingSmUpdatedSkipsElementObservers(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "Prop_A", "a-observer"),
		mkElem("urn:sm:1", "Prop_B", "b-observer"),
	)}
	routeAll(t, r, smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old")))
	out := routeDests(t, r, smUpdatedOf(withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"), "changed")))
	want := []string{"b-observer:SME_UPDATED:Prop_B"}
	if got := delivered(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// The snapshot advances past a mixed update: repeating the same state is a
// no-op update, and a later description-only change is one SmUpdated.
func TestSMEExpansion_MixedUpdateAdvancesSnapshot(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	routeAll(t, r,
		smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old")),
		smUpdatedOf(withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"), "one")),
	)
	out := routeDests(t, r, smUpdatedOf(withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "new"), "two")))
	if got, want := delivered(out), []string{"submodel-observer:SM_UPDATED"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("description-only update after a mixed one delivered %v, want %v", got, want)
	}
}

// An update that changes only the submodel outside its elements stays one
// submodel-level SmUpdated, delivered to the whole-submodel observer only:
// an element observer's element did not change.
func TestSMEExpansion_RestOnlyUpdateIsOneSmUpdated(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "", "submodel-observer"),
		mkElem("urn:sm:1", "Prop_A", "a-observer"),
	)}
	routeAll(t, r, smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")))
	out := routeDests(t, r, smUpdatedOf(withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b"), "changed")))
	want := []string{"submodel-observer:SM_UPDATED"}
	if got := delivered(out); !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered %v, want %v", got, want)
	}
}

// Deliberate: an update that changes nothing at all still goes out as one
// submodel-level SmUpdated. PostgreSQL reports every executed write (matrix
// scenario S7), and the bridge does not suppress what the source reported; MongoDB
// leaves no oplog entry for such a write, so nothing reaches the router.
func TestSMEExpansion_NoOpUpdateStaysSubmodelLevel(t *testing.T) {
	r := &BasicEventElementRouter{Index: indexWith(mkElem("urn:sm:1", "", "submodel-observer"))}
	routeAll(t, r, smCreatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")))
	out := routeDests(t, r, smUpdatedOf(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "b")))
	if got, want := delivered(out), []string{"submodel-observer:SM_UPDATED"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("no-op update delivered %v, want %v", got, want)
	}
}

// The expanded element events come in the MongoDB pre-image diff's order:
// deletions, creations, updates, each by idShort. Repeated runs give the same
// order (it used to follow Go's map iteration).
func TestSnapshotDiffer_ExpandOrderIsDeterministic(t *testing.T) {
	pre := submodelOf("urn:sm:1",
		propertyNamed("Upd_Z", "1"), propertyNamed("Del_Z", "1"), propertyNamed("Upd_A", "1"), propertyNamed("Del_A", "1"), propertyNamed("Keep", "k"))
	post := submodelOf("urn:sm:1",
		propertyNamed("New_Z", "1"), propertyNamed("Upd_Z", "2"), propertyNamed("Keep", "k"), propertyNamed("New_A", "1"), propertyNamed("Upd_A", "2"))
	want := []string{"SME_DELETED:Del_A", "SME_DELETED:Del_Z", "SME_CREATED:New_A", "SME_CREATED:New_Z", "SME_UPDATED:Upd_A", "SME_UPDATED:Upd_Z"}
	for run := 0; run < 20; run++ {
		d := &snapshotDiffer{}
		d.observe(smCreatedOf(pre), "urn:sm:1", true)
		evs, _ := expandOf(d, smUpdatedOf(post), "urn:sm:1")
		got := make([]string, len(evs))
		for i, e := range evs {
			got[i] = fmt.Sprintf("%s:%s", e.ChangeType(), e.ElementIDShortPath)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d: expanded %v, want %v", run, got, want)
		}
	}
}

// The bridge breaks a whole-submodel update (PostgreSQL) down into what the
// MongoDB source emits natively for the same change: element events, then
// the SmUpdated. Routing either must deliver the same events to every
// destination in the same order, in both perspectives. Only the interleaving
// across destinations may differ: the bridge sorts one update's element
// fan-out as a whole, MongoDB's items are routed one by one, and no ordering
// across topics is promised (ordering.go).
func TestSMEExpansion_SameDeliveryAsMongoDBSequence(t *testing.T) {
	pre := withDescription(smWithTwoProperties("urn:sm:1", "Prop_A", "a", "Prop_B", "old"), "before")
	post := withDescription(submodelOf("urn:sm:1", propertyNamed("Prop_B", "new"), propertyNamed("Prop_C", "c")), "after")
	regs := func() *Index {
		return indexWith(
			mkElem("urn:sm:1", "", "submodel-observer"),
			mkElem("urn:sm:1", "Prop_A", "a-observer"),
			mkElem("urn:sm:1", "Prop_B", "b-observer"),
			mkElem("urn:sm:1", "Prop_C", "c-observer"),
		)
	}
	ts := time.Now()
	priorA := propertyNamed("Prop_A", "a")
	mongoSequence := []event.Event{
		&event.SubmodelEvent{Type: event.SmeDeleted, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_A", PriorElement: priorA, Submodel: post, Timestamp: ts},
		&event.SubmodelEvent{Type: event.SmeCreated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_C", Element: post.SubmodelElements()[1], Submodel: post, Timestamp: ts},
		&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_B", Element: post.SubmodelElements()[0], Submodel: post, Timestamp: ts},
		&event.SubmodelEvent{Type: event.SmUpdated, Submodel: post, Timestamp: ts},
	}
	for _, p := range []Perspective{PerspectiveChange, PerspectiveObservable} {
		t.Run(string(p), func(t *testing.T) {
			pg := &BasicEventElementRouter{Perspective: p, Index: regs()}
			routeAll(t, pg, smCreatedOf(pre))
			pgOut := delivered(routeDests(t, pg, &event.SubmodelEvent{Type: event.SmUpdated, Submodel: post, Timestamp: ts}))

			mongo := &BasicEventElementRouter{Perspective: p, Index: regs()}
			routeAll(t, mongo, smCreatedOf(pre))
			var mongoOut []string
			for _, ev := range mongoSequence {
				mongoOut = append(mongoOut, delivered(routeDests(t, mongo, ev))...)
			}
			if len(pgOut) == 0 {
				t.Fatal("expansion delivered nothing")
			}
			if !reflect.DeepEqual(perTopic(pgOut), perTopic(mongoOut)) {
				t.Fatalf("expanded update delivered\n  %v\nMongoDB sequence delivered\n  %v", pgOut, mongoOut)
			}
		})
	}
}

// perTopic groups delivered lines by their topic, keeping their order.
func perTopic(lines []string) map[string][]string {
	m := map[string][]string{}
	for _, l := range lines {
		topic := l[:strings.Index(l, ":")]
		m[topic] = append(m[topic], l)
	}
	return m
}

// A native element event whose element is not the one its path names leaves
// the snapshot in an unknown state: it is evicted, not patched.
func TestSnapshotDiffer_PatchEvictsMismatchedElement(t *testing.T) {
	d := seeded(t)
	d.observe(&event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "Prop_B", Element: propertyNamed("Prop_X", "x")}, "urn:sm:1", true)
	if d.has("urn:sm:1") {
		t.Fatal("snapshot patched with an element under another idShort, want evicted")
	}
}

// The trailing SmUpdated of a mixed update is a stream item's own event, so
// it carries the item's barrier outcome into the registration-gap check: a
// drop the barrier timeout already reported is not counted a second time,
// while the same drop without a timeout is. Reached via a snapshot left
// behind for a submodel the index no longer holds, whose document declares a
// BasicEventElement observing itself: the whole submodel, which the
// submodel's own update would have reached.
func TestSMEExpansion_TrailingSmUpdatedCarriesBarrierOutcome(t *testing.T) {
	self := aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:A")
	before := withDescription(submodelWith("urn:sm:A", activeBEE("Evt", self), propertyNamed("Prop", "old")), "before")
	after := withDescription(submodelWith("urn:sm:A", activeBEE("Evt", self), propertyNamed("Prop", "new")), "after")
	for _, tc := range []struct {
		name     string
		timedOut bool
		want     int64
	}{
		{"barrier timed out", true, 0},
		{"barrier satisfied", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &BasicEventElementRouter{Index: indexWith()}
			snap := &snapshotDiffer{}
			snap.observe(smCreatedOf(before), "urn:sm:A", true)
			r.snapshots.store("urn:sm:A", snap.snaps["urn:sm:A"])
			r.gate.timedOut.Store(tc.timedOut)
			if out := routeDests(t, r, smUpdatedOf(after)); len(out) != 0 {
				t.Fatalf("delivered %v, want nothing", delivered(out))
			}
			if got := r.DroppedAfterBarrierCount(); got != tc.want {
				t.Errorf("DroppedAfterBarrierCount = %d, want %d", got, tc.want)
			}
		})
	}
}

// A submodel's own update that finds no whole-submodel observer is no
// registration gap when the document declares only element observers: such
// an update rightly reaches none of them.
func TestSMEExpansion_OwnUpdateWithOnlyElementObserversIsNoGap(t *testing.T) {
	bee := aastypes.NewBasicEventElement(modelRef(aastypes.NewKey(aastypes.KeyTypesSubmodel, "urn:sm:A"),
		aastypes.NewKey(aastypes.KeyTypesProperty, "Prop")), aastypes.DirectionOutput, aastypes.StateOfEventOn)
	bee.SetIDShort(strptr("Evt"))
	before := withDescription(submodelWith("urn:sm:A", bee, propertyNamed("Prop", "x")), "before")
	after := withDescription(submodelWith("urn:sm:A", bee, propertyNamed("Prop", "x")), "after")
	r := &BasicEventElementRouter{Index: indexWith()}
	snap := &snapshotDiffer{}
	snap.observe(smCreatedOf(before), "urn:sm:A", true)
	r.snapshots.store("urn:sm:A", snap.snaps["urn:sm:A"])
	if out := routeDests(t, r, smUpdatedOf(after)); len(out) != 0 {
		t.Fatalf("delivered %v, want nothing", delivered(out))
	}
	if got := r.DroppedAfterBarrierCount(); got != 0 {
		t.Errorf("DroppedAfterBarrierCount = %d, want 0", got)
	}
}
