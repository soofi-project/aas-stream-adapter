//go:build integration

package matrix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestAdapterPostgresAASSmoke proves the aas leg of the three-process
// PostgreSQL adapter topology (mirroring
// docker-compose.adapter.postgres-kafka.yml) works end-to-end: one AAS shell
// created via the real BaSyx Go REST API produces exactly one Kafka event.
func TestAdapterPostgresAASSmoke(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-aas"
		cpTopic = "matrix-adapter-postgres-aas-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "aas", topic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	shellID := fmt.Sprintf("https://example.com/shell/matrix-aas-smoke-%d", time.Now().UnixNano())
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before smoke completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateShell(map[string]any{
			"modelType": "AssetAdministrationShell",
			"id":        shellID,
			"assetInformation": map[string]any{
				"assetKind": "Instance",
			},
		})
	})

	findKafkaMsgByKey(ctx, t, in.brokers, topic, shellID, 30*time.Second)
	msgs := drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second)
	if n := countKey(msgs, shellID); n != 1 {
		t.Errorf("events with key %s = %d, want exactly 1\nstderr: %s", shellID, n, p.stderrForDiagnostics())
	}
}

// TestAdapterPostgresConceptDescriptionSmoke proves the conceptdescription
// leg of the topology works end-to-end.
func TestAdapterPostgresConceptDescriptionSmoke(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-cd"
		cpTopic = "matrix-adapter-postgres-cd-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "conceptdescription", topic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	cdID := fmt.Sprintf("https://example.com/cd/matrix-cd-smoke-%d", time.Now().UnixNano())
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before smoke completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateConceptDescription(map[string]any{
			"modelType": "ConceptDescription",
			"id":        cdID,
			"idShort":   "MatrixCDSmoke",
		})
	})

	findKafkaMsgByKey(ctx, t, in.brokers, topic, cdID, 30*time.Second)
	msgs := drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second)
	if n := countKey(msgs, cdID); n != 1 {
		t.Errorf("events with key %s = %d, want exactly 1\nstderr: %s", cdID, n, p.stderrForDiagnostics())
	}
}

// TestAdapterPostgresMatrix drives the S1-S9 catalogue end-to-end against
// the passthrough adapter wired to PostgreSQL (BaSyx Go) -> Kafka.
// Mirrors TestAdapterMongoMatrix.
//
// Granularity for S1-S9 matches MongoDB (S8's changeType classification is the
// one exception, documented below); traced against
// internal/source/postgres/submodel/adapter.go's resolveTouchedRoots /
// root_sme_id collapsing: PostgreSQL collapses a commit's element changes
// to their top-level
// ancestor the same way MongoDB's document-shape diff does, just via a
// different mechanism (WAL row resolution vs. pre-image diffing).
//
// S7 (NoOpWrite) was hypothesized as a divergence:
// PostgreSQLPropertyHandler.UpdateValueOnly issues an unconditional UPDATE
// with no value-equality guard, so PostgreSQL emits SmeUpdated(Prop1) even
// for a byte-identical write, unlike MongoDB (no oplog entry for an
// identical document write). This hypothesis was CONFIRMED empirically
// (S7 passes as written below).
//
// S8 (NonElementChange) is a second, UNANTICIPATED divergence discovered
// empirically: CreateSubmodel's upsert-via-PUT triggers a
// DELETE+INSERT of the submodel row/children in one WAL transaction (BaSyx
// Go replaces rather than updates in place against the normalized schema).
// The adapter's "first change on the root table wins" rule then classifies
// the whole commit as SmDeleted, not SmUpdated. See the comment on
// adapterPostgresExpectations["S8"].
func TestAdapterPostgresMatrix(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		eventTopic = "matrix-adapter-postgres-submodel"
		cpTopic    = "matrix-adapter-postgres-submodel-cp"
	)
	createKafkaTopic(t, in.brokers, eventTopic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "submodel", eventTopic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	// Warmup: same rationale as TestAdapterMongoMatrix — the adapter's WAL
	// slot only starts consuming once CreateSlot has run, so a submodel
	// created before that point is missed. Retry until an event lands.
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupID := fmt.Sprintf("https://example.com/sm/matrix-pg-warmup-%d", time.Now().UnixNano())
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
	_ = drainKafkaMessages(ctx, in.brokers, eventTopic, 1*time.Second)

	for _, sc := range Scenarios {
		sc := sc
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runAdapterPostgresScenario(ctx, t, api, p, in, eventTopic, sc)
		})
	}
}

// adapterPostgresExpectations is the per-scenario expectation table for the
// PostgreSQL + BaSyx-Go + passthrough-adapter cell. See the TestAdapterPostgresMatrix
// doc comment for the S1-S6/S8/S9-vs-S7 rationale.
var adapterPostgresExpectations = map[string]adapterExpectation{
	"S1": {changeType: "Updated", keySuffix: "/Prop1", elementIDShort: "Prop1"},
	"S2": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S3": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S4": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S5": {changeType: "Created", keySuffix: ""},
	"S6": {changeType: "Updated", keySuffix: "/Container", elementIDShort: "Container"},
	"S7": {changeType: "Updated", keySuffix: "/Prop1", elementIDShort: "Prop1"},
	// S8 empirically diverges from the brief's hypothesis (which assumed
	// SmUpdated, matching MongoDB). CreateSubmodel's upsert issues a PUT,
	// which BaSyx Go implements against the normalized schema as a DELETE of
	// the existing submodel row/children followed by an INSERT of the new
	// ones, both inside one WAL transaction. The
	// adapter classifies a commit by the FIRST change observed on the root
	// table, which is the DELETE — so the mutate emits SmDeleted with a nil
	// payload (deletes never re-query), not SmUpdated. Confirmed empirically
	// by draining well past the mutate: exactly two events ever
	// arrive for the bare submodelID key (seed SmCreated, mutate SmDeleted),
	// no trailing SmCreated.
	"S8": {changeType: "Deleted", keySuffix: ""},
	"S9": {changeType: "Updated", keySuffix: "/UnwatchedProp", elementIDShort: "UnwatchedProp"},
}

// runAdapterPostgresScenario drives one scenario through the PostgreSQL cell.
// The per-scenario work lives in the shared runAdapterScenario; this wrapper
// only binds the cell's expectation table and id namespace. The noEvent branch
// of the shared runner is dormant here — every PostgreSQL scenario
// (including S7, per the hypothesis documented on
// adapterPostgresExpectations) is expected to produce an event.
func runAdapterPostgresScenario(ctx context.Context, t *testing.T, api *BasyxAPI, p *adapterProc, in pgInfra, eventTopic string, sc MatrixScenario) {
	t.Helper()
	runAdapterScenario(ctx, t, api, p, in.brokers, eventTopic, "matrix-pg", adapterPostgresExpectations, sc)
}
