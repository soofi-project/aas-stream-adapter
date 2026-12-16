package route

import (
	"reflect"
	"sort"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// These tests pin routing at element granularity (#333): the sources report
// a change at the element that changed, so an update of a collection or
// entity is a change of its own attributes and reaches no observer below it,
// while a created or deleted element, and an updated atomic element (a list,
// an annotated relationship), still reach the observers below them.

func topicsOf(t *testing.T, r *BasicEventElementRouter, ev event.Event) []string {
	t.Helper()
	var out []string
	for _, o := range routeDests(t, r, ev) {
		out = append(out, o.Topic)
	}
	sort.Strings(out)
	return out
}

func TestIndex_LookupChange_DescendantsOnlyWhenAsked(t *testing.T) {
	ix := indexWith(
		mkElem("urn:sm:1", "", "whole"),
		mkElem("urn:sm:1", "SMC_1", "container"),
		mkElem("urn:sm:1", "SMC_1.P", "deep"),
		mkElem("urn:sm:1", "Other", "other"),
	)
	topics := func(path string, descendants bool) []string {
		var out []string
		for _, d := range ix.LookupChange("urn:sm:1", path, descendants) {
			out = append(out, d.MessageTopic)
		}
		sort.Strings(out)
		return out
	}
	if got, want := topics("SMC_1", false), []string{"container", "whole"}; !reflect.DeepEqual(got, want) {
		t.Errorf("LookupChange(SMC_1, false) = %v, want %v", got, want)
	}
	if got, want := topics("SMC_1", true), []string{"container", "deep", "whole"}; !reflect.DeepEqual(got, want) {
		t.Errorf("LookupChange(SMC_1, true) = %v, want %v", got, want)
	}
	if got, want := topics("", false), []string{"whole"}; !reflect.DeepEqual(got, want) {
		t.Errorf("LookupChange(\"\", false) = %v, want %v", got, want)
	}
	if got, want := topics("", true), []string{"container", "deep", "other", "whole"}; !reflect.DeepEqual(got, want) {
		t.Errorf("LookupChange(\"\", true) = %v, want %v", got, want)
	}
}

// containerObservers is the matrix's container fixture: observers of the
// leaf Container.Prop1 (R2), of the container (R3) and of the whole
// submodel (R4).
func containerObservers() *Index {
	return indexWith(
		mkElem("urn:sm:1", "Container.Prop1", "R2"),
		mkElem("urn:sm:1", "Container", "R3"),
		mkElem("urn:sm:1", "", "R4"),
	)
}

func TestRoute_ElementGranularity_ChangePerspective(t *testing.T) {
	smc := buildSMC("Container", buildProp("Prop1"))
	prop2 := buildProp("Prop2")
	cases := []struct {
		name string
		ev   *event.SubmodelEvent
		want []string
	}{
		// S2: a leaf update reaches its own and its ancestors' observers.
		{"leaf updated", &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
			ElementIDShortPath: "Container.Prop1", Element: buildProp("Prop1")}, []string{"R2", "R3", "R4"}},
		// S4: a sibling created next to Prop1 does not reach Prop1's observer.
		{"sibling created", &event.SubmodelEvent{Type: event.SmeCreated, SubmodelID: "urn:sm:1",
			ElementIDShortPath: "Container.Prop2", Element: prop2}, []string{"R3", "R4"}},
		// The container's own attributes changed: not Prop1's change.
		{"container own update", &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
			ElementIDShortPath: "Container", Element: smc}, []string{"R3", "R4"}},
		// A deleted or created container takes its children with it.
		{"container deleted", &event.SubmodelEvent{Type: event.SmeDeleted, SubmodelID: "urn:sm:1",
			ElementIDShortPath: "Container", PriorElement: smc}, []string{"R2", "R3", "R4"}},
		{"container created", &event.SubmodelEvent{Type: event.SmeCreated, SubmodelID: "urn:sm:1",
			ElementIDShortPath: "Container", Element: smc}, []string{"R2", "R3", "R4"}},
		// An update whose element type is unknown errs towards delivery.
		{"untyped update", &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
			ElementIDShortPath: "Container"}, []string{"R2", "R3", "R4"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &BasicEventElementRouter{Index: containerObservers()}
			if got := topicsOf(t, r, tc.ev); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("delivered to %v, want %v", got, tc.want)
			}
		})
	}
}

// An atomic element (list, annotated relationship) is reported as a whole,
// so its update reaches the observers of what is inside it.
func TestRoute_ElementGranularity_AtomicUpdateReachesInside(t *testing.T) {
	list := buildSML("SML_1", buildProp(""))
	are := aastypes.NewAnnotatedRelationshipElement()
	are.SetIDShort(strptr("ARE_1"))
	r := &BasicEventElementRouter{Index: indexWith(
		mkElem("urn:sm:1", "SML_1[0]", "item"),
		mkElem("urn:sm:1", "ARE_1.Ann", "annotation"),
	)}
	if got := topicsOf(t, r, &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
		ElementIDShortPath: "SML_1", Element: list}); !reflect.DeepEqual(got, []string{"item"}) {
		t.Errorf("list update delivered to %v, want [item]", got)
	}
	if got := topicsOf(t, r, &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
		ElementIDShortPath: "ARE_1", Element: are}); !reflect.DeepEqual(got, []string{"annotation"}) {
		t.Errorf("annotated relationship update delivered to %v, want [annotation]", got)
	}
}

// Observable perspective: a container's own update no longer reaches the
// observer of a child (so neither a spurious update, case 9, nor a spurious
// delete, case 10, for a child that was never there). An atomic list keeps
// both cases, since the router cannot see inside it.
func TestRoute_ElementGranularity_ObservableCases9And10OnlyForAtomic(t *testing.T) {
	smc := buildSMC("SMC_1", buildProp("Other"))
	post := submodelOf("urn:sm:1", smc)
	r := &BasicEventElementRouter{Perspective: PerspectiveObservable, Index: indexWith(
		beeElem("urn:sm:1", "SMC_1.Missing", "Evt", "child-observer"),
		beeElem("urn:sm:1", "SMC_1.Other", "Evt2", "other-observer"),
	)}
	ev := &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "SMC_1",
		Element: smc, Submodel: post, Timestamp: time.Now()}
	if out := routeDests(t, r, ev); len(out) != 0 {
		t.Fatalf("container own update delivered %v, want nothing", delivered(out))
	}

	list := buildSML("SML_1", buildProp(""))
	listPost := submodelOf("urn:sm:1", list)
	r = &BasicEventElementRouter{Perspective: PerspectiveObservable, Index: indexWith(
		beeElem("urn:sm:1", "SML_1[0]", "Evt", "present"),
		beeElem("urn:sm:1", "SML_1[1]", "Evt2", "absent"),
	)}
	ev = &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: "SML_1",
		Element: list, Submodel: listPost, Timestamp: time.Now()}
	got := map[string]string{}
	for _, o := range routeDests(t, r, ev) {
		got[o.Topic] = o.Event.ChangeType()
	}
	want := map[string]string{"present": "SME_UPDATED", "absent": "SME_DELETED"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("list update delivered %v, want %v (cases 9 and 10)", got, want)
	}
}

// A list nested in a collection, with collections as items: an update of the
// list reaches the observer of a property inside a list item (descendant
// match into the atomic list), the collection's and the submodel's observers
// (ancestors), but not the observer of a sibling of the list inside the
// collection. An updated sibling reaches neither the list's nor its items'
// observers.
func TestRoute_ElementGranularity_ListInsideCollection(t *testing.T) {
	item := buildSMC("", buildProp("p"))
	list := buildSML("L", item)
	ix := func() *Index {
		return indexWith(
			mkElem("urn:sm:1", "C.L[0].p", "item-prop"),
			mkElem("urn:sm:1", "C.L", "list"),
			mkElem("urn:sm:1", "C.x", "sibling"),
			mkElem("urn:sm:1", "C", "container"),
			mkElem("urn:sm:1", "", "whole"),
		)
	}
	r := &BasicEventElementRouter{Index: ix()}
	if got, want := topicsOf(t, r, &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
		ElementIDShortPath: "C.L", Element: list}), []string{"container", "item-prop", "list", "whole"}; !reflect.DeepEqual(got, want) {
		t.Errorf("list update delivered to %v, want %v", got, want)
	}
	r = &BasicEventElementRouter{Index: ix()}
	if got, want := topicsOf(t, r, &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1",
		ElementIDShortPath: "C.x", Element: buildProp("x")}), []string{"container", "sibling", "whole"}; !reflect.DeepEqual(got, want) {
		t.Errorf("sibling update delivered to %v, want %v", got, want)
	}
}
