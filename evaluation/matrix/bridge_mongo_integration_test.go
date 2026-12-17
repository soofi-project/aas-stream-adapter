//go:build integration

package matrix

import (
	"context"
	"testing"
)

// TestBridgeMongoMatrix drives the S1-S9 catalogue end-to-end against the
// BasicEventElement-driven bridge (cmd/bridge) wired to MongoDB (BaSyx Java)
// → NATS, asserting per-scenario which registration levels (R1-R5) receive
// routed events.
//
// Each scenario creates a fresh submodel with the scenario's elements and
// BasicEventElements at the registration levels that the scenario exercises
// (bridgeScenarioFixture, shared with the PostgreSQL cell). R4 (whole-submodel
// observer) is always present as a positive control for pipeline liveness.
//
// Registration-level subject mapping (per cell and scenario, see
// bridgeCell.scopedSubject):
//
//	R1 → "r1-…"  (exact element match)
//	R2 → "r2-…"  (deep-path descendant match)
//	R3 → "r3-…"  (parent container match)
//	R4 → "r4-…"  (whole-submodel match)
//	R5 → n/a     (unregistered — no BEE, never fires)
//
// The bridge runs in change mode (EVENT_PERSPECTIVE default).  Assertions
// check event PRESENCE per level, not match kind — the match-kind assertions
// live on the unit level and, end-to-end, in
// TestBridgePostgresObservable.
func TestBridgeMongoMatrix(t *testing.T) {
	ctx := context.Background()

	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)

	bin := buildBridge(ctx, t)
	p := startBridge(ctx, t, bin, in.mongoHostURI, natsURL, "bridge-matrix-events", "bridge-matrix-cp", nil)

	api := NewBasyxAPI(in.basyxURL)

	cell := bridgeCell{name: "bridge-mongo", expectations: bridgeMongoExpectations}
	bridgeWarmup(t, api, p, natsFeed(natsURL), cell.name)

	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeScenario(t, api, p, natsFeed(natsURL), sc, cell)
		})
	}
}

// bridgeMongoExpectations defines per-scenario which registration levels should
// receive an event. The source reports a change at the element that changed: S2
// and S6 arrive at Container.Prop1, so R2 matches exactly and R3/R4 as
// ancestors; S3 arrives as Prop1 updated plus Prop2 created. S4 creates the
// sibling NewProp, which R2 (Container.Prop1) does not observe, so only R3 and
// R4 fire. Before element granularity both backends reported the change at
// Container, and R2 fired on S4 too, as a descendant match.
//
// S7 (NoOpWrite) fires nothing here: a byte-identical document write produces
// no oplog entry at all on MongoDB. The PostgreSQL cell diverges on exactly
// this row — see bridgePostgresExpectations.
var bridgeMongoExpectations = map[string]map[RegistrationLevel]bool{
	"S1": {R1ExactElement: true, R4WholeSubmodel: true},
	"S2": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S3": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S4": {R3ParentContainer: true, R4WholeSubmodel: true},
	"S5": {},
	"S6": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S7": {},
	"S8": {},
	"S9": {},
}
