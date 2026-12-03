package route

import (
	"slices"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// These tests pin how a whole-submodel delete finds its registrations (#291).
// The Maintainer removes a deleted submodel's own BasicEventElements from the
// index, at the latest after the delete barrier timed out. A delete that
// carries the submodel's prior image routes those BEEs from the image, so it
// no longer depends on that timing, and the index contributes only BEEs that
// live in other submodels. MongoDB puts the pre-image into Submodel,
// PostgreSQL into PriorSubmodel.

const delID = "urn:sm:del"

// deleteShapes are the two ways a source attaches the prior image.
var deleteShapes = []struct {
	name string
	mk   func(prior aastypes.ISubmodel) *event.SubmodelEvent
}{
	{"mongo pre-image", func(prior aastypes.ISubmodel) *event.SubmodelEvent {
		return &event.SubmodelEvent{Type: event.SmDeleted, Submodel: prior}
	}},
	{"postgres prior", func(prior aastypes.ISubmodel) *event.SubmodelEvent {
		return &event.SubmodelEvent{Type: event.SmDeleted, Submodel: aastypes.NewSubmodel(delID), PriorSubmodel: prior}
	}},
}

var perspectives = []Perspective{PerspectiveChange, PerspectiveObservable}

func sortedTopics(t *testing.T, r *BasicEventElementRouter, ev *event.SubmodelEvent) []string {
	t.Helper()
	got := routedTopics(routeDests(t, r, ev))
	slices.Sort(got)
	return got
}

func TestRouteDelete_FromPriorImage(t *testing.T) {
	self := submodelWithBEE(delID, "Prop_A", "t-self")
	inactive := withBEEState(submodelWithBEE(delID, "Prop_A", "t-off"), aastypes.StateOfEventOff)
	cross := submodelWithCrossBEE(delID, "urn:sm:other", "", "t-cross")
	other := crossElem("urn:sm:W", delID, "", "t-w")

	cases := []struct {
		name  string
		index []scanner.DiscoveredEventElement
		prior aastypes.ISubmodel
		want  []string
	}{
		{"index already removed the BEE", nil, self, []string{"t-self"}},
		{"index still holds the BEE", DiscoverFromSubmodel(self), self, []string{"t-self"}},
		{"index holds an older topic", DiscoverFromSubmodel(submodelWithBEE(delID, "Prop_A", "t-old")), self, []string{"t-self"}},
		{"inactive BEE in the image", nil, inactive, nil},
		{"BEE in the image observes another submodel", nil, cross, nil},
		{"BEE in another submodel observes the deleted one", []scanner.DiscoveredEventElement{other}, self, []string{"t-self", "t-w"}},
		{"only the other submodel's BEE", []scanner.DiscoveredEventElement{other}, aastypes.NewSubmodel(delID), []string{"t-w"}},
	}
	for _, p := range perspectives {
		for _, shape := range deleteShapes {
			for _, tc := range cases {
				t.Run(string(p)+"/"+shape.name+"/"+tc.name, func(t *testing.T) {
					r := &BasicEventElementRouter{Index: indexWith(tc.index...), Perspective: p}
					got := sortedTopics(t, r, shape.mk(tc.prior))
					if !slices.Equal(got, tc.want) {
						t.Errorf("routed to %v, want %v", got, tc.want)
					}
				})
			}
		}
	}
}

// Without a prior image (an id-only delete) the index is all there is, as
// before #291.
func TestRouteDelete_WithoutPriorImageUsesIndex(t *testing.T) {
	for _, p := range perspectives {
		t.Run(string(p), func(t *testing.T) {
			idOnly := &event.SubmodelEvent{Type: event.SmDeleted, Submodel: aastypes.NewSubmodel(delID)}
			r := &BasicEventElementRouter{Index: indexWith(DiscoverFromSubmodel(submodelWithBEE(delID, "Prop_A", "t-self"))...), Perspective: p}
			if got := sortedTopics(t, r, idOnly); !slices.Equal(got, []string{"t-self"}) {
				t.Errorf("routed to %v, want [t-self] from the index", got)
			}
			r = &BasicEventElementRouter{Index: NewIndex(), Perspective: p}
			if got := sortedTopics(t, r, idOnly); len(got) != 0 {
				t.Errorf("routed to %v, want nothing", got)
			}
		})
	}
}
