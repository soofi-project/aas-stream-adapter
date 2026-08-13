//go:build integration

package submodel

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// BaSyx Go leaves submodel_element.id_short, .category and .position nullable
// (see database/base.sql in basyx-go-components — none carry NOT NULL), and
// category in particular is NULL for essentially every element BaSyx writes,
// because it is optional in AAS and nothing populates it.
//
// The reconstruction path scanned those columns into plain string/int, so the
// first change to any such element killed the WAL stream with
// "cannot scan NULL into *string" and took the adapter down with it.
// That was invisible until the PostgreSQL adapter was first deployed against a
// real BaSyx Go database for the write-path evaluation.
//
// The schema below is the subset of base.sql these queries touch, kept
// nullable exactly as upstream declares it — the point of the test is the
// nullability, so relaxing it here would test nothing.
func setupNullableSchema(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	for _, stmt := range []string{
		`DROP TABLE IF EXISTS blob_element, property_element, submodel_element, submodel_payload, submodel CASCADE`,
		`CREATE TABLE submodel (
			id                  BIGSERIAL PRIMARY KEY,
			submodel_identifier varchar(2048) UNIQUE NOT NULL,
			id_short            varchar(128),
			category            varchar(128),
			kind                int
		)`,
		// LEFT JOINed by queryCoreSubmodel; every payload column is nullable.
		`CREATE TABLE submodel_payload (
			submodel_id                         BIGINT PRIMARY KEY REFERENCES submodel(id) ON DELETE CASCADE,
			description_payload                 JSONB,
			displayname_payload                 JSONB,
			administrative_information_payload  JSONB,
			embedded_data_specification_payload JSONB,
			extensions_payload                  JSONB,
			qualifiers_payload                  JSONB,
			supplemental_semantic_ids_payload   JSONB
		)`,
		`CREATE TABLE submodel_element (
			id            BIGSERIAL PRIMARY KEY,
			submodel_id   BIGINT NOT NULL REFERENCES submodel(id) ON DELETE CASCADE,
			root_sme_id   BIGINT REFERENCES submodel_element(id) ON DELETE CASCADE,
			parent_sme_id BIGINT REFERENCES submodel_element(id) ON DELETE CASCADE,
			position      INTEGER,
			id_short      varchar(128),
			category      varchar(128),
			model_type    int NOT NULL,
			idshort_path  TEXT NOT NULL,
			depth         BIGINT
		)`,
		`CREATE TABLE property_element (
			id             BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			value_type     int NOT NULL,
			value_text     TEXT,
			value_num      NUMERIC,
			value_bool     BOOLEAN,
			value_time     TIME,
			value_date     DATE,
			value_datetime TIMESTAMPTZ
		)`,
		`CREATE TABLE blob_element (
			id           BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			content_type TEXT,
			value        BYTEA
		)`,
		// One submodel, one top-level Property (model_type 11) with NULL
		// id_short, category and position — the shape BaSyx Go actually writes.
		`INSERT INTO submodel (id, submodel_identifier, id_short, category, kind)
		 VALUES (1, 'urn:sm:nulltest', 'NullTest', NULL, 0)`,
		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (5, 1, 5, NULL, NULL, 'BatteryLevel', NULL, 11, 'BatteryLevel')`,
		`INSERT INTO property_element (id, value_type, value_text, value_num)
		 VALUES (5, 7, NULL, 42.0)`,
		// A child Property with NULL id_short too, to cover queryChildElements.
		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (6, 1, 5, 5, NULL, NULL, NULL, 11, 'BatteryLevel.child')`,
		`INSERT INTO property_element (id, value_type, value_num) VALUES (6, 7, 1.0)`,
		// A Blob (model_type 15) with NULL content_type — also nullable.
		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (7, 1, 7, NULL, 1, 'Manual', NULL, 15, 'Manual')`,
		`INSERT INTO blob_element (id, content_type, value) VALUES (7, NULL, NULL)`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup: %v\nstatement: %s", err, stmt)
		}
	}
}

func TestReconstruct_NullableColumns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	setupNullableSchema(ctx, t, pool)

	// The submodel table's id_short, category and kind are nullable too. This
	// path fails *silently*: handleInsert/handleUpdate catch a readFullSubmodel
	// error and degrade to an id-only stub, so a NULL here does not crash the
	// adapter — it quietly strips the content out of every SM_CREATED /
	// SM_UPDATED while the events keep flowing.
	t.Run("assembleSubmodelMap", func(t *testing.T) {
		sm, err := assembleSubmodelMap(ctx, pool, "urn:sm:nulltest", nil)
		if err != nil {
			t.Fatalf("assembleSubmodelMap: %v", err)
		}
		if sm["idShort"] != "NullTest" {
			t.Errorf("idShort = %v, want NullTest", sm["idShort"])
		}
		if _, ok := sm["category"]; ok {
			t.Errorf("category present (%v), want omitted when NULL", sm["category"])
		}
	})

	// The call the adapter actually makes. It must not just succeed — it must
	// return a submodel that still carries its elements, since the failure mode
	// is a caught error degrading to an id-only stub rather than a crash.
	t.Run("readFullSubmodel", func(t *testing.T) {
		sm, err := readFullSubmodel(ctx, pool, "urn:sm:nulltest", nil)
		if err != nil {
			t.Fatalf("readFullSubmodel: %v", err)
		}
		if got := sm.IDShort(); got == nil || *got != "NullTest" {
			t.Errorf("IDShort() = %v, want NullTest", got)
		}
		if got := sm.Category(); got != nil {
			t.Errorf("Category() = %q, want nil when NULL", *got)
		}
		if n := len(sm.SubmodelElements()); n != 2 {
			t.Errorf("got %d submodel elements, want 2 — reconstruction degraded to a stub", n)
		}
	})

	// This is the exact call that crashed the adapter: the WAL change carries
	// the element's numeric id, and the adapter re-queries it.
	t.Run("assembleSubmodelElementMap", func(t *testing.T) {
		elem, err := assembleSubmodelElementMap(ctx, pool, "5", nil)
		if err != nil {
			t.Fatalf("assembleSubmodelElementMap: %v", err)
		}
		if elem["idShort"] != "BatteryLevel" {
			t.Errorf("idShort = %v, want BatteryLevel", elem["idShort"])
		}
		if _, ok := elem["category"]; ok {
			t.Errorf("category present (%v), want omitted when NULL", elem["category"])
		}
	})

	t.Run("querySubmodelElements", func(t *testing.T) {
		root := map[string]any{}
		if err := querySubmodelElements(ctx, pool, "urn:sm:nulltest", root, nil); err != nil {
			t.Fatalf("querySubmodelElements: %v", err)
		}
		// Two top-level elements: the Property and the Blob.
		elements, ok := root["submodelElements"].([]any)
		if !ok || len(elements) != 2 {
			t.Fatalf("submodelElements = %#v, want 2 elements", root["submodelElements"])
		}
	})

	t.Run("blobWithNullContentType", func(t *testing.T) {
		elem, err := assembleSubmodelElementMap(ctx, pool, "7", nil)
		if err != nil {
			t.Fatalf("assembleSubmodelElementMap(blob): %v", err)
		}
		if _, ok := elem["contentType"]; ok {
			t.Errorf("contentType present (%v), want omitted when NULL", elem["contentType"])
		}
	})

	t.Run("queryChildElements", func(t *testing.T) {
		children, err := queryChildElements(ctx, pool, 5, nil)
		if err != nil {
			t.Fatalf("queryChildElements: %v", err)
		}
		if len(children) != 1 {
			t.Fatalf("got %d children, want 1", len(children))
		}
		child, _ := children[0].(map[string]any)
		if _, ok := child["idShort"]; ok {
			t.Errorf("idShort present (%v), want omitted when NULL", child["idShort"])
		}
	})
}
