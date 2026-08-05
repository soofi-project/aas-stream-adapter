//go:build integration

package matrix

import (
	"context"
	"testing"
)

// TestBridgePostgresMatrix drives the S1-S9 catalogue end-to-end against the
// BasicEventElement-driven bridge (cmd/bridge) wired to PostgreSQL (BaSyx Go)
// → NATS, asserting per-scenario which registration levels (R1-R5) receive
// routed events. Task #111; the fourth and last cell of #105.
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
	bridgeWarmup(t, api, p, natsURL, cell.name)

	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeScenario(t, api, p, natsURL, sc, cell)
		})
	}
}

// bridgePostgresExpectations defines per-scenario which registration levels
// receive a routed event on the PostgreSQL cell.
//
// The headline result is GRANULARITY EQUIVALENCE with MongoDB: every row
// except S7 matches bridgeMongoExpectations. This CONTRADICTS the premise in
// #111's original description ("the WAL source emits natively deep element
// paths, so exact-match cases fire more often than on MongoDB"). #109 already
// showed why on the adapter side: the PostgreSQL source collapses a commit's
// SubmodelElement-family row changes onto their top-level ancestor via
// root_sme_id (docs/knowledge/findings/postgresql/element-aenderungen-root-row.md),
// which lands on the same top-level-idShort granularity MongoDB's pre-image
// diff produces — a different mechanism, the same observable granularity.
// This cell confirms the equivalence one layer higher, through the routing
// index: S2/S3/S4/S6 deliver to R2 (descendant match on the collapsed
// container event) and R3/R4, not to a hypothetical exact R2 match.
//
// S7 (NoOpWrite) is the one divergence, and this cell shows it reaching an
// actual subscriber rather than merely being emitted:
// PostgreSQLPropertyHandler.UpdateValueOnly issues an UPDATE with no
// value-equality guard, so a byte-identical PATCH still produces a WAL record
// and hence SmeUpdated(Prop1)
// (docs/knowledge/findings/postgresql/noop-write-emits-event.md, #109). On
// MongoDB the identical write produces no oplog entry at all, so nothing is
// routed and bridgeMongoExpectations["S7"] is empty.
//
// S8 (NonElementChange) expects no routed events, matching MongoDB, but for a
// different reason: the mutate's PUT upsert is a DELETE+INSERT of the submodel
// row and its children — including the BasicEventElement rows — in one WAL
// transaction (docs/knowledge/findings/postgresql/submodel-put-replace-emits-delete.md).
// The scenario registers no BEEs to begin with, so nothing can fire; what the
// row exercises here is that the maintainer survives seeing registrations
// disappear and reappear underneath it. The barrier submodel that follows the
// mutate is what proves the index is still live afterwards.
var bridgePostgresExpectations = map[string]map[RegistrationLevel]bool{
	"S1": {R1ExactElement: true, R4WholeSubmodel: true},
	"S2": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S3": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S4": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S5": {},
	"S6": {R2DeepPath: true, R3ParentContainer: true, R4WholeSubmodel: true},
	"S7": {R1ExactElement: true, R4WholeSubmodel: true},
	"S8": {},
	"S9": {},
}
