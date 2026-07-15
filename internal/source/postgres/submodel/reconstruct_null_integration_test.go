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
// "cannot scan NULL into *string" and took the adapter down with it (#136).
// That was invisible until the PostgreSQL adapter was first deployed against a
// real BaSyx Go database for the write-path evaluation (#125).
//
// The schema below is the subset of base.sql these queries touch, kept
// nullable exactly as upstream declares it — the point of the test is the
// nullability, so relaxing it here would test nothing.
func setupNullableSchema(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	for _, stmt := range []string{
		`DROP TABLE IF EXISTS property_element, submodel_element, submodel CASCADE`,
		`CREATE TABLE submodel (
			id                  BIGSERIAL PRIMARY KEY,
			submodel_identifier varchar(2048) UNIQUE NOT NULL,
			id_short            varchar(128),
			category            varchar(128),
			kind                int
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

	// This is the exact call that crashed the adapter: the WAL change carries
	// the element's numeric id, and the adapter re-queries it.
	t.Run("assembleSubmodelElementMap", func(t *testing.T) {
		elem, err := assembleSubmodelElementMap(ctx, pool, "5")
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
		if err := querySubmodelElements(ctx, pool, "urn:sm:nulltest", root); err != nil {
			t.Fatalf("querySubmodelElements: %v", err)
		}
		elements, ok := root["submodelElements"].([]any)
		if !ok || len(elements) != 1 {
			t.Fatalf("submodelElements = %#v, want 1 element", root["submodelElements"])
		}
	})

	t.Run("queryChildElements", func(t *testing.T) {
		children, err := queryChildElements(ctx, pool, 5)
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
