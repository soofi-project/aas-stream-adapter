//go:build integration

package submodel

import (
	"context"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// BaSyx Go stores xs:time, xs:date and xs:dateTime in TIME, DATE and
// TIMESTAMPTZ columns (property_element.value_*, range_element.min_*/max_*).
// pgx reads those in binary format, which has no plan into a *string: the
// first Nameplate with a DateOfManufacture stopped the replica engine, and the
// slot redelivered the commit on every restart.
//
// The reconstruction reads them with BaSyx Go's own read expression, so the
// event carries the lexical value BaSyx' REST API returns for the element. The
// expected strings below are what BaSyx Go 1.0.0-rc.6 returned for the same
// writes (2026-11-24): BaSyx itself drops time zone offsets of xs:time and
// converts xs:dateTime to the session zone, so the REST value, not the written
// one, is the reference. The session runs in UTC, as the replica pool pins it.
func TestReconstruct_TemporalLexicalForm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	setupNullableSchema(ctx, t, pool)
	if _, err := pool.Exec(ctx, `CREATE TABLE range_element (
		id           BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
		value_type   int NOT NULL,
		min_text     TEXT,        max_text     TEXT,
		min_num      NUMERIC,     max_num      NUMERIC,
		min_time     TIME,        max_time     TIME,
		min_date     DATE,        max_date     DATE,
		min_datetime TIMESTAMPTZ, max_datetime TIMESTAMPTZ
	)`); err != nil {
		t.Fatalf("create range_element: %v", err)
	}

	xsTime, xsDate, xsDateTime := int(aastypes.DataTypeDefXSDTime), int(aastypes.DataTypeDefXSDDate), int(aastypes.DataTypeDefXSDDateTime)
	insertElement := func(id int64, name string, modelType int) {
		t.Helper()
		if _, err := pool.Exec(ctx, `
			INSERT INTO submodel_element
				(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
			VALUES ($1, 1, $1, NULL, NULL, $2, NULL, $3, $4)`, id, name, modelType, name); err != nil {
			t.Fatalf("insert element %d: %v", id, err)
		}
	}

	props := []struct {
		name      string
		id        int64
		valueType int
		column    string
		store     string // what BaSyx writes into the column: the lexical input
		want      string // what BaSyx' REST API returns
	}{
		{"date", 30, xsDate, "value_date", "2024-09-08", "2024-09-08"},
		{"date before year 1000", 31, xsDate, "value_date", "0099-01-01", "0099-01-01"},
		{"time", 32, xsTime, "value_time", "10:00:00", "10:00:00"},
		{"time with offset (dropped by BaSyx)", 33, xsTime, "value_time", "10:00:00+02:00", "10:00:00"},
		{"time with fraction", 34, xsTime, "value_time", "10:00:00.5", "10:00:00.5"},
		{"dateTime in UTC", 35, xsDateTime, "value_datetime", "2024-01-01T10:00:00Z", "2024-01-01T10:00:00+00:00"},
		{"dateTime with offset and fraction", 36, xsDateTime, "value_datetime", "2024-01-01T10:00:00.123+02:00", "2024-01-01T08:00:00.123+00:00"},
	}
	for _, p := range props {
		insertElement(p.id, p.name, 11)
		if _, err := pool.Exec(ctx,
			`INSERT INTO property_element (id, value_type, `+p.column+`) VALUES ($1, $2, $3)`,
			p.id, p.valueType, p.store); err != nil {
			t.Fatalf("insert property %d: %v", p.id, err)
		}
	}
	for _, p := range props {
		t.Run("property "+p.name, func(t *testing.T) {
			elem := map[string]any{}
			if err := fillPropertyElement(ctx, pool, p.id, elem); err != nil {
				t.Fatalf("fillPropertyElement: %v", err)
			}
			if got, _ := elem["value"].(string); got != p.want {
				t.Errorf("value = %#v, want %q", elem["value"], p.want)
			}
		})
	}

	ranges := []struct {
		name               string
		id                 int64
		valueType          int
		minCol, maxCol     string
		minStore, maxStore string
		wantMin, wantMax   string
	}{
		{"date", 40, xsDate, "min_date", "max_date", "2024-01-01", "2024-12-31", "2024-01-01", "2024-12-31"},
		{"time", 41, xsTime, "min_time", "max_time", "08:00:00", "17:30:00.25", "08:00:00", "17:30:00.25"},
		{"dateTime", 42, xsDateTime, "min_datetime", "max_datetime",
			"2024-01-01T10:00:00+02:00", "2024-01-02T10:00:00Z", "2024-01-01T08:00:00+00:00", "2024-01-02T10:00:00+00:00"},
	}
	for _, r := range ranges {
		insertElement(r.id, "range "+r.name, 12)
		if _, err := pool.Exec(ctx,
			`INSERT INTO range_element (id, value_type, `+r.minCol+`, `+r.maxCol+`) VALUES ($1, $2, $3, $4)`,
			r.id, r.valueType, r.minStore, r.maxStore); err != nil {
			t.Fatalf("insert range %d: %v", r.id, err)
		}
	}
	for _, r := range ranges {
		t.Run("range "+r.name, func(t *testing.T) {
			elem := map[string]any{}
			if err := fillRangeElement(ctx, pool, r.id, elem); err != nil {
				t.Fatalf("fillRangeElement: %v", err)
			}
			if got, _ := elem["min"].(string); got != r.wantMin {
				t.Errorf("min = %#v, want %q", elem["min"], r.wantMin)
			}
			if got, _ := elem["max"].(string); got != r.wantMax {
				t.Errorf("max = %#v, want %q", elem["max"], r.wantMax)
			}
		})
	}
}
