//go:build integration

package matrix

import (
	"context"
	"testing"
)

// TestBridgePostgresMatrix drives the S1-S9 catalogue end-to-end against the
// BasicEventElement-driven bridge (cmd/bridge) wired to PostgreSQL (BaSyx Go)
// → NATS, asserting per-scenario which registration levels (R1-R5) receive
// routed events. The fourth and last cell of the matrix.
//
// Structure is shared with TestBridgeMongoMatrix through runBridgeScenario and
// bridgeScenarioFixture — the registration topology per scenario is
// backend-independent, only the expectation table differs. The bridge runs in
// change mode (EVENT_PERSPECTIVE default); the observable perspective has its
// own test below.
//
// Kafka is deliberately absent: the bridge publishes to NATS, and an unused
// broker container is real cost on a machine where container pressure is a
// documented stability problem. Hence startPostgresStack rather than
// startPostgresInfra.
func TestBridgePostgresMatrix(t *testing.T) {
	ctx := context.Background()

	stack := startPostgresStack(ctx, t)
	natsURL := startNATS(ctx, t)

	bin := buildBridge(ctx, t)
	p := startPostgresBridge(ctx, t, bin, stack, natsURL,
		"bridge-pg-matrix-events", "bridge-pg-matrix-cp", nil)

	api := NewBasyxAPI(stack.basyxURL)

	cell := bridgeCell{name: "bridge-pg", expectations: bridgePostgresExpectations}
	bridgeWarmup(t, api, p, natsFeed(natsURL), cell.name)

	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeScenario(t, api, p, natsFeed(natsURL), sc, cell)
		})
	}
}

// bridgePostgresExpectations defines per-scenario which registration levels
// receive a routed event on the PostgreSQL cell.
//
// The headline result is GRANULARITY EQUIVALENCE with MongoDB: every row
// matches bridgeMongoExpectations. The two sources reach the same
// granularity by different mechanisms: MongoDB by diffing the pre- and
// post-image of the submodel document, PostgreSQL by mapping each changed
// row of the commit to the element it belongs to.
// This cell confirms the equivalence one layer higher, through the routing
// index: the PostgreSQL source reports at the changed element too (#333),
// so S2/S3/S6 deliver to R2 by an exact match and to R3/R4 as ancestors, and
// S4 (a new sibling of R2's Prop1) reaches only R3/R4.
//
// S7 (NoOpWrite) routes nothing, as on MongoDB. BaSyx Go still writes the
// identical value (a WAL record with a new db_updated_at), but the source
// compares it with the replica's state before the commit and derives no
// event for unchanged content. Until then this row was the one
// divergence between the backends.
//
// S8 (NonElementChange) expects no routed events, matching MongoDB, but for a
// different reason: the mutate's PUT upsert is a DELETE+INSERT of the submodel
// row and its children — including the BasicEventElement rows — in one WAL
// transaction; the adapter reports it as one whole-submodel update.
// The scenario registers no BEEs to begin with, so nothing can fire; what the
// row exercises here is that the maintainer survives seeing registrations
// disappear and reappear underneath it. The barrier submodel that follows the
// mutate is what proves the index is still live afterwards.
var bridgePostgresExpectations = map[string]map[RegistrationLevel]bool{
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
