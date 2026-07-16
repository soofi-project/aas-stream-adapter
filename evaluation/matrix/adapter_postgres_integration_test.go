//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestAdapterPostgresAASSmoke proves the aas leg of the three-process
// PostgreSQL adapter topology (mirroring docker-compose.adapter.postgres-kafka.yml,
// #137) works end-to-end: one AAS shell created via the real BaSyx Go REST
// API produces exactly one Kafka event. Task #109.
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
// leg of the topology works end-to-end. Task #109.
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
// the passthrough adapter wired to PostgreSQL (BaSyx Go) -> Kafka. Task
// #109; mirrors TestAdapterMongoMatrix (#108).
//
// Granularity for S1-S9 matches MongoDB (S8's changeType classification is the
// one exception, documented below); traced against
// internal/source/postgres/submodel/adapter.go's resolveTouchedRoots /
// root_sme_id collapsing (docs/knowledge/findings/postgresql/element-aenderungen-root-row.md),
// PostgreSQL collapses a commit's element changes to their top-level
// ancestor the same way MongoDB's document-shape diff does, just via a
// different mechanism (WAL row resolution vs. pre-image diffing).
//
// S7 (NoOpWrite) was hypothesized as a divergence, per
// docs/superpowers/specs/2026-07-16-postgres-matrix-cell-design.md §6:
// PostgreSQLPropertyHandler.UpdateValueOnly issues an unconditional UPDATE
// with no value-equality guard, so PostgreSQL emits SmeUpdated(Prop1) even
// for a byte-identical write, unlike MongoDB (no oplog entry for an
// identical document write). This hypothesis was CONFIRMED empirically in
// Task 5 (S7 passes as written below).
//
// S8 (NonElementChange) is a second, UNANTICIPATED divergence discovered
// empirically in Task 5: CreateSubmodel's upsert-via-PUT triggers a
// DELETE+INSERT of the submodel row/children in one WAL transaction (BaSyx
// Go replaces rather than updates in place against the normalized schema).
// docs/knowledge/findings/postgresql/wal-transaction-grouping.md's "first
// change on the root table wins" rule then classifies the whole commit as
// SmDeleted, not SmUpdated. See the comment on adapterPostgresExpectations["S8"].
// Task 6 records this in docs/knowledge/findings/postgresql/.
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
	// ones, both inside one WAL transaction. Per
	// docs/knowledge/findings/postgresql/wal-transaction-grouping.md, the
	// adapter classifies a commit by the FIRST change observed on the root
	// table, which is the DELETE — so the mutate emits SmDeleted with a nil
	// payload (deletes never re-query), not SmUpdated. Confirmed empirically
	// in Task 5 by draining well past the mutate: exactly two events ever
	// arrive for the bare submodelID key (seed SmCreated, mutate SmDeleted),
	// no trailing SmCreated. See Task 6 for the docs/knowledge/findings write-up.
	"S8": {changeType: "Deleted", keySuffix: ""},
	"S9": {changeType: "Updated", keySuffix: "/UnwatchedProp", elementIDShort: "UnwatchedProp"},
}

// runAdapterPostgresScenario mirrors runAdapterMongoScenario (adapter_mongo_integration_test.go)
// but has no noEvent branch: unlike MongoDB, every PostgreSQL scenario in
// adapterPostgresExpectations (including S7, per the hypothesis above) is
// expected to produce an event, so the barrier-drain no-op path from the
// Mongo cell doesn't apply here. If Task 5 Step 2 shows S7 does NOT emit an
// event, restore that branch (copy it from runAdapterMongoScenario) instead
// of deleting this comment.
func runAdapterPostgresScenario(ctx context.Context, t *testing.T, api *BasyxAPI, p *adapterProc, in pgInfra, eventTopic string, sc MatrixScenario) {
	t.Helper()

	exp, ok := adapterPostgresExpectations[sc.ID]
	if !ok {
		t.Fatalf("no adapter expectation for %s", sc.ID)
	}

	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/matrix-pg-%s-%d", sc.ID, time.Now().UnixNano()),
	}

	if err := sc.Seed(api, ids); err != nil {
		t.Fatalf("%s: seed: %v", sc.ID, err)
	}
	if sc.ID != "S5" {
		findKafkaMsgByKey(ctx, t, in.brokers, eventTopic, ids.SubmodelID, 30*time.Second)
	}

	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: mutate: %v", sc.ID, err)
	}

	key := ids.SubmodelID + exp.keySuffix
	wantCount := 1
	if exp.keySuffix == "" && sc.ID != "S5" {
		wantCount = 2 // S8: seed SmCreated + mutate SmDeleted, both bare-smID keyed
	}
	msg := pickNthEventByKey(ctx, t, in.brokers, eventTopic, key, wantCount, 30*time.Second)

	msgs := drainKafkaMessages(ctx, in.brokers, eventTopic, 1*time.Second)
	if n := countKey(msgs, key); n != wantCount {
		t.Errorf("%s: events with key %s = %d, want exactly %d", sc.ID, key, n, wantCount)
	}

	payload := decodePayload(t, msg)

	if !strings.HasSuffix(payload.SourceSemanticID, "/"+exp.changeType) {
		t.Errorf("%s: SourceSemanticID = %q, want suffix /%s", sc.ID, payload.SourceSemanticID, exp.changeType)
	}

	keys := observableKeys(payload.Observable)
	if len(keys) == 0 {
		t.Fatalf("%s: empty ObservableReference", sc.ID)
	}
	if keys[0].Type != "Submodel" || keys[0].Value != ids.SubmodelID {
		t.Errorf("%s: ObservableReference[0] = %s:%s, want Submodel:%s", sc.ID, keys[0].Type, keys[0].Value, ids.SubmodelID)
	}
	switch {
	case exp.elementIDShort != "":
		if len(keys) != 2 {
			t.Errorf("%s: ObservableReference len = %d, want 2 (Submodel + SubmodelElement)", sc.ID, len(keys))
		} else if keys[1].Type != "SubmodelElement" || keys[1].Value != exp.elementIDShort {
			t.Errorf("%s: ObservableReference[1] = %s:%s, want SubmodelElement:%s",
				sc.ID, keys[1].Type, keys[1].Value, exp.elementIDShort)
		}
	default:
		if len(keys) != 1 {
			t.Errorf("%s: ObservableReference len = %d, want 1 (Submodel only for a whole-submodel event)", sc.ID, len(keys))
		}
	}

	if exp.changeType == "Deleted" {
		// SmDeleted events carry no payload body (the adapter never
		// re-queries a deleted row); see the S8 comment on
		// adapterPostgresExpectations for why S8 lands here.
		if payload.Payload != nil {
			t.Errorf("%s: payload = %v, want nil for a Deleted event", sc.ID, payload.Payload)
		}
		return
	}

	body, ok := payload.Payload.(map[string]any)
	if !ok {
		t.Fatalf("%s: payload is %T, want map[string]any", sc.ID, payload.Payload)
	}
	switch {
	case exp.elementIDShort != "":
		if idShort, _ := body["idShort"].(string); idShort != exp.elementIDShort {
			t.Errorf("%s: payload idShort = %v, want %s", sc.ID, body["idShort"], exp.elementIDShort)
		}
		if _, leaked := body["submodelElements"]; leaked {
			t.Errorf("%s: element-granular payload unexpectedly carries submodelElements (whole-submodel fallback?)", sc.ID)
		}
	default:
		if _, missing := body["submodelElements"]; !missing {
			t.Errorf("%s: whole-submodel payload missing submodelElements", sc.ID)
		}
	}
}
