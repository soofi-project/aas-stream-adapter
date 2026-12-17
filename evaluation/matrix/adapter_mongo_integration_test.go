//go:build integration

package matrix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestAdapterMongoMatrix drives the S1-S9 catalogue end-to-end against the
// passthrough (mirror) adapter wired to MongoDB (BaSyx Java) → Kafka, asserting
// per-scenario change-type, Kafka key, ObservableReference shape, and payload
// granularity. The first matrix cell.
//
// Adapter-flavour collapse: R1-R5 (BasicEventElement registration levels)
// don't apply to the passthrough adapter — it has no registrations and emits
// every observed change. So the per-scenario expectation lives here, in
// adapterMongoExpectations, derived from the MongoDB submodel diff semantics
// (internal/source/mongo/submodel/diff.go: top-level idShort granularity).
//
// S4/S7 are the two cells whose granularity is backend-dependent; this
// matrix settles them empirically. The PostgreSQL cell mirrors the
// expectation to keep the two backends uniform.
func TestAdapterMongoMatrix(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)

	const (
		eventTopic = "matrix-adapter-mongo"
		cpTopic    = "matrix-adapter-mongo-cp"
	)
	createKafkaTopic(t, in.brokers, eventTopic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startAdapter(ctx, t, bin, in, eventTopic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	// Warmup: the adapter live-tails (no backfill), so a submodel created
	// before its change stream opens is missed. Retry a throwaway create
	// (unique id per attempt guarantees a fresh insert → a change event
	// each poll) until an event lands. hasExited is re-checked every
	// iteration so an early adapter crash surfaces immediately with
	// stderr, instead of hanging the full warmup timeout.
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupID := fmt.Sprintf("https://example.com/sm/matrix-warmup-%d", time.Now().UnixNano())
		if err := api.CreateSubmodel(map[string]any{
			"modelType": "Submodel",
			"id":        warmupID,
			"idShort":   "Warmup",
			"submodelElements": []map[string]any{
				{"modelType": "Property", "idShort": "Prop", "valueType": "xs:string", "value": "warmup"},
			},
		}); err != nil {
			return fmt.Errorf("warmup create: %w", err)
		}
		_, err := tryReadOneKafkaMessage(ctx, in.brokers, eventTopic, time.Second)
		return err
	})
	// Wait until the warmup's retry burst has settled, so the first scenario
	// starts against a quiet stream. This does NOT remove anything: the drain
	// reads from offset 0 with no consumer group, so warmup messages stay on
	// the topic and every later drain sees them again. Counting assertions are
	// unaffected because every key is scoped to a unique per-scenario
	// submodel id (warmup keys are matrix-warmup-<nanos>).
	_ = drainKafkaMessages(ctx, in.brokers, eventTopic, 1*time.Second)

	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runAdapterMongoScenario(ctx, t, api, p, in, eventTopic, sc)
		})
	}
}

// adapterExpectation is the per-scenario passthrough-adapter expectation:
// the matrix's R1-R5 dimension collapses because the adapter has no
// registrations — every observed change fires exactly as the MongoDB source
// emits it. See the test header for the rationale.
type adapterExpectation struct {
	// changeType is the suffix of the payload's changeType after the last '/'
	// ("create" / "update" / "delete"). Empty for noEvent scenarios.
	changeType string
	// keySuffix is appended to the submodelID to form the Kafka key of the
	// mutate event (e.g. "/Container"). Empty means whole-submodel event
	// (key == submodelID).
	keySuffix string
	// elementPath, when non-empty, is the dotted idShort path of the changed
	// element: the ObservableReference carries one key per segment after the
	// Submodel key, each of the segment's concrete type, and the payload is
	// the single element named by the last segment (no submodelElements
	// wrapper). Empty means whole-submodel event: ObservableReference is just
	// the Submodel key, payload carries submodelElements.
	elementPath string
	// noEvent signals the mutate is expected to produce NO Kafka event
	// (S7 NoOpWrite). The test writes a barrier submodel after the mutate
	// and asserts the mutated submodel's key count did not grow.
	noEvent bool
}

// adapterMongoExpectations is the per-scenario expectation table for the MongoDB
// + BaSyx-Java + passthrough-adapter cell, derived from the element-granular
// diff of internal/source/mongo/submodel/diff.go: a change inside Container is
// reported at the changed child. S2 is an update of Container.Prop1, S4 a create
// of Container.NewProp, S6 a delete of Container.Prop1. S3 (PUT of the container
// with Prop1 changed and Prop2 added) emits two events, Prop1 updated and Prop2
// created; the row pins the update, and the create arrives under its own key.
// Before element granularity all four arrived as one update of Container.
//
// S7 (NoOpWrite) settles empirically here: a no-op emits no event. Note what
// this cell does and does not prove — a PATCH writing back an identical value
// makes BaSyx rewrite the document byte-identically, so MongoDB logs no oplog
// entry and no change event ever reaches the adapter. S7 is therefore green at
// the MongoDB layer and never exercises the adapter-side suppression in
// internal/source/mongo/submodel/mapping.go (verified by reverting
// tryDiff and watching S7 stay green). That suppression is pinned by the unit
// test TestDiff_NoOpWriteEmitsNoEvent; this cell pins the observable promise.
var adapterMongoExpectations = map[string]adapterExpectation{
	"S1": {changeType: "update", keySuffix: "/Prop1", elementPath: "Prop1"},
	"S2": {changeType: "update", keySuffix: "/Container/Prop1", elementPath: "Container.Prop1"},
	"S3": {changeType: "update", keySuffix: "/Container/Prop1", elementPath: "Container.Prop1"},
	"S4": {changeType: "create", keySuffix: "/Container/NewProp", elementPath: "Container.NewProp"},
	"S5": {changeType: "create", keySuffix: ""}, // bare smID; payload = whole submodel
	"S6": {changeType: "delete", keySuffix: "/Container/Prop1", elementPath: "Container.Prop1"},
	"S7": {noEvent: true},
	"S8": {changeType: "update", keySuffix: ""}, // bare smID; non-element change → SmUpdated whole submodel
	"S9": {changeType: "update", keySuffix: "/UnwatchedProp", elementPath: "UnwatchedProp"},
}

// runAdapterMongoScenario drives one scenario through the MongoDB cell. The
// per-scenario work lives in the shared runAdapterScenario; this wrapper only
// binds the cell's expectation table and id namespace.
func runAdapterMongoScenario(ctx context.Context, t *testing.T, api *BasyxAPI, p *adapterProc, in infra, eventTopic string, sc MatrixScenario) {
	t.Helper()
	runAdapterScenario(t, api, p, kafkaAdapterFeed{ctx: ctx, brokers: in.brokers, topic: eventTopic}, "matrix-mongo", adapterMongoExpectations, sc)
}
