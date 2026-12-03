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

// temporalTypedRelease is the last BaSyx Go release whose schema (v1.2.3)
// stores temporal values in typed columns.
const temporalTypedRelease = "1.1.5"

// storageContext reads the temporal storage from the schema marker of the
// database behind pool, as the Deriver does, and puts it on ctx for tests
// that call the Property and Range readers directly. want, if non-zero, is
// the storage the test's fixture assumes.
func storageContext(ctx context.Context, t *testing.T, pool *pgxpool.Pool, want temporalStorage) context.Context {
	t.Helper()
	s, err := (&schemaStorage{}).get(ctx, pool)
	if err != nil {
		t.Fatalf("temporal storage: %v", err)
	}
	if want != 0 && s != want {
		t.Fatalf("temporal storage = %d, the fixture assumes %d", s, want)
	}
	return withTemporalStorage(ctx, s)
}

// From schema v1.2.4 (BaSyx Go 1.1.6) BaSyx keeps xs:date, xs:time and
// xs:dateTime values verbatim in value_text, min_text and max_text; patch
// 1_2_4 drops the nine typed columns. The reconstruction must then read the
// text column and pass it through unchanged, offsets and fractional seconds
// included. A missing typed column would fail the query, so this test also
// shows that no typed column is referenced on v1.2.4.
func TestReconstruct_TemporalTextStorage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pool, err := pgxpool.New(ctx, itest.StartBasyxGoSchema(ctx, t))
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	seedNullableRows(ctx, t, pool)
	ctx = storageContext(ctx, t, pool, temporalText)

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
		value     string
	}{
		{"date", 30, xsDate, "2024-09-08"},
		{"date with offset", 31, xsDate, "2024-09-08+02:00"},
		{"time with offset", 32, xsTime, "10:00:00+02:00"},
		{"time with fraction", 33, xsTime, "10:00:00.5"},
		{"dateTime with Z", 34, xsDateTime, "2024-01-01T10:00:00Z"},
		{"dateTime with offset and fraction", 35, xsDateTime, "2024-01-01T10:00:00.123456789-05:30"},
		{"dateTime without zone", 36, xsDateTime, "2024-01-01T10:00:00"},
	}
	for _, p := range props {
		insertElement(p.id, p.name, 11)
		if _, err := pool.Exec(ctx,
			`INSERT INTO property_element (id, value_type, value_text) VALUES ($1, $2, $3)`,
			p.id, p.valueType, p.value); err != nil {
			t.Fatalf("insert property %d: %v", p.id, err)
		}
	}
	for _, p := range props {
		t.Run("property "+p.name, func(t *testing.T) {
			elem := map[string]any{}
			if err := fillPropertyElement(ctx, pool, p.id, elem); err != nil {
				t.Fatalf("fillPropertyElement: %v", err)
			}
			if got, _ := elem["value"].(string); got != p.value {
				t.Errorf("value = %#v, want %q", elem["value"], p.value)
			}
		})
	}

	ranges := []struct {
		name      string
		id        int64
		valueType int
		min, max  string
	}{
		{"date", 40, xsDate, "2024-01-01", "2024-12-31"},
		{"time", 41, xsTime, "08:00:00+01:00", "17:30:00.25"},
		{"dateTime", 42, xsDateTime, "2024-01-01T10:00:00+02:00", "2024-01-02T10:00:00.5Z"},
		{"dateTime min only", 43, xsDateTime, "2024-01-01T10:00:00+02:00", ""},
	}
	for _, r := range ranges {
		insertElement(r.id, "range "+r.name, 12)
		var maxText any
		if r.max != "" {
			maxText = r.max
		}
		if _, err := pool.Exec(ctx,
			`INSERT INTO range_element (id, value_type, min_text, max_text) VALUES ($1, $2, $3, $4)`,
			r.id, r.valueType, r.min, maxText); err != nil {
			t.Fatalf("insert range %d: %v", r.id, err)
		}
	}
	for _, r := range ranges {
		t.Run("range "+r.name, func(t *testing.T) {
			elem := map[string]any{}
			if err := fillRangeElement(ctx, pool, r.id, elem); err != nil {
				t.Fatalf("fillRangeElement: %v", err)
			}
			if got, _ := elem["min"].(string); got != r.min {
				t.Errorf("min = %#v, want %q", elem["min"], r.min)
			}
			if r.max == "" {
				if _, ok := elem["max"]; ok {
					t.Errorf("max = %#v, want absent", elem["max"])
				}
			} else if got, _ := elem["max"].(string); got != r.max {
				t.Errorf("max = %#v, want %q", elem["max"], r.max)
			}
		})
	}
}
