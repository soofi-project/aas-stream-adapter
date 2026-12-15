package route

import (
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestRoute_ChangeMode_SpecMatrix is the end-to-end routing matrix for the
// IDTA observation cases: three BasicEventElement registrations, modelled on
// the IDTA Discussion Paper's own examples, share one Index (one router per
// pipeline) and are routed against in sequence -- the scenario a single scan-then-route session
// actually produces in the running bridge. Each event must fire only for its
// own observed target; none of the three matching mechanisms (intra-submodel,
// cross-submodel, AAS-level) may leak into another's event. Change
// perspective only; the observable perspective is covered in
// router_perspective_test.go.
//
// Registrations (all placed in one dedicated "Subscriptions" submodel, the
// Discussion Paper's own placement option for collecting event elements):
//
//   - PRN: intra-submodel -- observes its own containing submodel
//     (Sec. 5.3.2's procurement-workflow pattern: an event fires when a PRN
//     Submodel instance is created/updated).
//   - BOM: cross-submodel -- observes a *different* submodel, the BOM
//     (Sec. 5.2.4: a BasicEventElement monitoring the BOM Submodel for
//     structural/metadata changes such as a component replacement).
//   - Shell: AAS-level -- observes the AssetAdministrationShell itself
//     (Sec. 5.3: notified when e.g. a new Submodel is added to the AAS).
func TestRoute_ChangeMode_SpecMatrix(t *testing.T) {
	const (
		subscriptionsSubmodel = "urn:sm:Subscriptions"
		prnSubmodel           = "urn:sm:PRN"
		bomSubmodel           = "urn:sm:BOM"
		conveyorAAS           = "urn:aas:Conveyor"
	)

	prnReg := beeElem(prnSubmodel, "", "Events.PRN", "procurement/prn")
	bomReg := crossSubmodelBeeElem(subscriptionsSubmodel, bomSubmodel, "", "Events.BOM", "bom/component-replaced")
	shellReg := aasBeeElem(subscriptionsSubmodel, conveyorAAS, "Events.Shell", "aas/structural-change")

	// One Index, one router per pipeline, as cmd/bridge wires them.
	index := indexWith(prnReg, bomReg, shellReg)
	submodels := &BasicEventElementRouter{Index: index}
	shells := &AasRouter{Index: index}

	cases := []struct {
		name      string
		r         mirror.Router
		ev        event.Event
		wantTopic string
	}{
		{"intra-submodel PRN creation fires only the PRN registration", submodels, smEvent(prnSubmodel), "procurement/prn"},
		{"cross-submodel BOM change fires only the BOM registration", submodels, smEvent(bomSubmodel), "bom/component-replaced"},
		{"AAS-level structural change fires only the Shell registration", shells, aasEv(conveyorAAS, event.SmRefAdded), "aas/structural-change"},
		{"the Subscriptions submodel bookkept in the index but observed by no registration produces ordinary traffic, not a match", submodels, smEvent(subscriptionsSubmodel), ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := routeDests(t, tc.r, tc.ev)
			if tc.wantTopic == "" {
				if len(out) != 0 {
					t.Fatalf("Route = %v, want 0 events", out)
				}
				return
			}
			if len(out) != 1 {
				t.Fatalf("Route = %v, want 1 routed event", out)
			}
			if out[0].Topic != tc.wantTopic {
				t.Errorf("Topic = %q, want %q", out[0].Topic, tc.wantTopic)
			}
		})
	}
}
