//go:build integration

package submodel

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// setupMonitoredSchema extends setupNullableSchema's minimal BaSyx-Go-shaped
// schema (submodel, submodel_payload, submodel_element, property_element,
// blob_element — seeded with test data) with EMPTY stub tables for every
// other table in monitoredTables (adapter.go). Adapter.New's CreatePublication
// runs `CREATE PUBLICATION ... FOR TABLE <monitoredTables>`, which fails if
// any of those tables does not exist — so a real WAL-driven adapter test needs
// the whole set to exist, even though this test only ever writes to
// property_element.
func setupMonitoredSchema(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	setupNullableSchema(ctx, t, pool)

	for _, stmt := range []string{
		`DROP TABLE IF EXISTS submodel_semantic_id_reference, multilanguage_property_value,
			range_element, file_element, reference_element, relationship_element,
			annotated_relationship_element, entity_element, operation_element,
			basic_event_element, submodel_element_list, submodel_element_payload,
			submodel_element_semantic_id_reference_key, submodel_element_semantic_id_reference
			CASCADE`,
		`CREATE TABLE submodel_semantic_id_reference (
			id   BIGINT PRIMARY KEY REFERENCES submodel(id) ON DELETE CASCADE,
			type int NOT NULL
		)`,
		`CREATE TABLE multilanguage_property_value (
			id                  BIGSERIAL PRIMARY KEY,
			submodel_element_id BIGINT NOT NULL REFERENCES submodel_element(id) ON DELETE CASCADE,
			language            TEXT NOT NULL,
			text                TEXT NOT NULL
		)`,
		`CREATE TABLE range_element (
			id            BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			value_type    int NOT NULL,
			min_text      TEXT,  max_text      TEXT,
			min_num       NUMERIC, max_num     NUMERIC,
			min_time      TIME,   max_time     TIME,
			min_date      DATE,   max_date     DATE,
			min_datetime  TIMESTAMPTZ, max_datetime TIMESTAMPTZ
		)`,
		`CREATE TABLE file_element (
			id           BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			content_type TEXT,
			file_name    TEXT,
			value        TEXT
		)`,
		`CREATE TABLE reference_element (
			id    BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			value JSONB
		)`,
		`CREATE TABLE relationship_element (
			id     BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			first  JSONB,
			second JSONB
		)`,
		`CREATE TABLE annotated_relationship_element (
			id     BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			first  JSONB,
			second JSONB
		)`,
		`CREATE TABLE entity_element (
			id                 BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			entity_type        int NOT NULL,
			global_asset_id    TEXT,
			specific_asset_ids JSONB DEFAULT '[]'
		)`,
		`CREATE TABLE operation_element (
			id                 BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			input_variables    JSONB DEFAULT '[]',
			output_variables   JSONB DEFAULT '[]',
			inoutput_variables JSONB DEFAULT '[]'
		)`,
		`CREATE TABLE basic_event_element (
			id             BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			observed       JSONB,
			direction      int NOT NULL,
			state          int NOT NULL,
			message_topic  TEXT,
			message_broker JSONB,
			last_update    TIMESTAMPTZ,
			min_interval   INTERVAL,
			max_interval   INTERVAL
		)`,
		`CREATE TABLE submodel_element_list (
			id                       BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			order_relevant           BOOLEAN,
			semantic_id_list_element JSONB,
			type_value_list_element  int NOT NULL,
			value_type_list_element  int
		)`,
		`CREATE TABLE submodel_element_payload (
			submodel_element_id BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			description_payload JSONB DEFAULT '[]',
			displayname_payload JSONB DEFAULT '[]',
			administrative_information_payload JSONB DEFAULT '[]',
			embedded_data_specification_payload JSONB DEFAULT '[]',
			supplemental_semantic_ids_payload JSONB DEFAULT '[]',
			extensions_payload JSONB DEFAULT '[]',
			qualifiers_payload JSONB
		)`,
		`CREATE TABLE submodel_element_semantic_id_reference (
			id   BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			type int NOT NULL
		)`,
		`CREATE TABLE submodel_element_semantic_id_reference_key (
			id           BIGSERIAL PRIMARY KEY,
			reference_id BIGINT NOT NULL REFERENCES submodel_element_semantic_id_reference(id) ON DELETE CASCADE,
			position     INTEGER NOT NULL,
			type         int NOT NULL,
			value        TEXT NOT NULL,
			UNIQUE(reference_id, position)
		)`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup monitored schema: %v\nstatement: %s", err, stmt)
		}
	}
}

// awaitNonCheckpointItem reads from ch until it receives an item that carries
// an Event (skipping any CheckpointOnly items — see mirror.StreamItem), or
// fails the test after timeout. Real WAL delivery under testcontainers can
// take a couple of seconds, so callers pass a generous timeout.
func awaitNonCheckpointItem(t *testing.T, ch <-chan mirror.StreamItem, timeout time.Duration) mirror.StreamItem {
	t.Helper()

	deadline := time.After(timeout)
	for {
		select {
		case it, ok := <-ch:
			if !ok {
				t.Fatal("adapter stream channel closed before an event arrived")
			}
			if !it.CheckpointOnly {
				return it
			}
		case <-deadline:
			t.Fatalf("timed out after %s waiting for a non-checkpoint-only stream item", timeout)
		}
	}
}

// TestPostgresSubmodel_WholeEntityMode_SmUpdated proves that with
// Config.WholeEntityEvents true, mutating a detail-table row (property_element)
// via a real WAL stream (not a fixture cdc.TxGroup, as Task 3's unit tests
// used) produces a whole-submodel SmUpdated event carrying the full
// reconstructed submodel — not a per-element SmeUpdated. This closes the loop
// Task 3 left open: the unit tests proved buildWholeEntityEvents in isolation,
// this proves the adapter's actual Start/streamLoop path wires it correctly
// against Postgres logical replication.
func TestPostgresSubmodel_WholeEntityMode_SmUpdated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	// Reuses reconstruct_null_integration_test.go's minimal BaSyx-Go-shaped
	// submodel (urn:sm:nulltest) with two top-level elements (Property
	// "BatteryLevel" id=5, Blob "Manual" id=7) and a child Property under
	// BatteryLevel (id=6), plus empty stub tables for every other table
	// monitoredTables lists — CreatePublication needs them all to exist.
	setupMonitoredSchema(ctx, t, pool)

	a, err := New(ctx, Config{
		ReplURI:           conns.ReplURI,
		QueryURI:          conns.QueryURI,
		SlotName:          "whole_entity_itest_slot",
		PublicationName:   "whole_entity_itest_pub",
		WholeEntityEvents: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { a.Close() })

	ch, err := a.Start(ctx, mirror.Checkpoint(nil))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	// A detail-table-only write: BaSyx Go never bumps the submodel row for an
	// element-only write (see docs/knowledge/findings/postgresql/
	// element-aenderungen-root-row.md), so this exercises handleElementChanges
	// -> buildWholeEntityEvents, not handleTransaction's submodel-row branch.
	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 99 WHERE id = 5`); err != nil {
		t.Fatalf("update property_element: %v", err)
	}

	item := awaitNonCheckpointItem(t, ch, 60*time.Second)

	se, ok := item.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", item.Event)
	}
	if se.Type != event.SmUpdated {
		t.Fatalf("Type = %v, want SmUpdated (whole-entity mode must emit whole-submodel events)", se.Type)
	}
	if se.Submodel == nil {
		t.Fatal("Submodel is nil, want the reconstructed submodel")
	}
	// The point of whole-entity mode is that the event carries the full
	// reconstructed submodel, not a stub — mirror the depth of assertion
	// reconstruct_null_integration_test.go's readFullSubmodel subtest uses.
	if n := len(se.Submodel.SubmodelElements()); n != 2 {
		t.Errorf("got %d submodel elements, want 2 (whole-entity read degraded to a stub?)", n)
	}
}

// TestPostgresSubmodel_WholeEntityMode_OffProducesSmeUpdated is the regression
// guard: the SAME detail-table mutation, against a real WAL stream, with
// WholeEntityEvents left at its default (false), must still produce the
// default per-element SmeUpdated — proving whole-entity mode is opt-in and
// does not change default behavior. Task 3's unit tests already proved this
// with fixture TxGroups; this closes the loop with a real stream.
func TestPostgresSubmodel_WholeEntityMode_OffProducesSmeUpdated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	setupMonitoredSchema(ctx, t, pool)

	a, err := New(ctx, Config{
		ReplURI:         conns.ReplURI,
		QueryURI:        conns.QueryURI,
		SlotName:        "whole_entity_off_itest_slot",
		PublicationName: "whole_entity_off_itest_pub",
		// WholeEntityEvents intentionally left unset (false, the default).
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { a.Close() })

	ch, err := a.Start(ctx, mirror.Checkpoint(nil))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 99 WHERE id = 5`); err != nil {
		t.Fatalf("update property_element: %v", err)
	}

	item := awaitNonCheckpointItem(t, ch, 60*time.Second)

	se, ok := item.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", item.Event)
	}
	if se.Type != event.SmeUpdated {
		t.Fatalf("Type = %v, want SmeUpdated (default mode must stay element-granular)", se.Type)
	}
	if se.Submodel != nil {
		t.Errorf("Submodel = %v, want nil for a default-mode element event", se.Submodel)
	}
	if se.Element == nil {
		t.Fatal("Element is nil, want the read-back changed element")
	}
	if got := se.Element.IDShort(); got == nil || *got != "BatteryLevel" {
		t.Errorf("Element.IDShort() = %v, want BatteryLevel", got)
	}
}
