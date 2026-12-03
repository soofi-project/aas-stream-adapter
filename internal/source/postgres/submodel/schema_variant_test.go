package submodel

import (
	"context"
	"errors"
	"strings"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq/pgqtest"
)

// typedTemporalColumns are the nine columns schema v1.2.4 drops.
var typedTemporalColumns = []string{
	"value_time", "value_date", "value_datetime",
	"min_time", "min_date", "min_datetime",
	"max_time", "max_date", "max_datetime",
}

// A version the guard accepts but the reconstruction cannot map would fail
// every Property and Range read at runtime, so the two lists must agree.
func TestEveryGuardedVersionHasATemporalStorage(t *testing.T) {
	for _, v := range cdc.SupportedSchemaVersions {
		if _, err := temporalStorageFor(v); err != nil {
			t.Errorf("guarded schema %s: %v", v, err)
		}
	}
	for v := range temporalStorageByVersion {
		found := false
		for _, g := range cdc.SupportedSchemaVersions {
			found = found || g == v
		}
		if !found {
			t.Errorf("temporal storage for %s, which the guard refuses", v)
		}
	}
}

func TestTemporalStoragePerVersion(t *testing.T) {
	for version, want := range map[string]temporalStorage{
		"v1.1.4": temporalTyped, "v1.1.11": temporalTyped, "v1.2.3": temporalTyped,
		"v1.2.4": temporalText,
	} {
		got, err := temporalStorageFor(version)
		if err != nil || got != want {
			t.Errorf("temporalStorageFor(%s) = %d, %v; want %d", version, got, err, want)
		}
	}
	for _, version := range []string{"", "v1.2.5", "v9.9.9"} {
		if _, err := temporalStorageFor(version); !errors.Is(err, ErrUnknownTemporalStorage) {
			t.Errorf("temporalStorageFor(%q) error = %v, want ErrUnknownTemporalStorage", version, err)
		}
	}
}

// v1.2.3 reads all nine typed columns; v1.2.4 names none of them, since the
// patch dropped them and naming one fails the query.
func TestTemporalColumnsPerStorage(t *testing.T) {
	typed := propertyTemporalColumns(temporalTyped) + rangeTemporalColumns(temporalTyped, "min") + rangeTemporalColumns(temporalTyped, "max")
	text := propertyTemporalColumns(temporalText) + rangeTemporalColumns(temporalText, "min") + rangeTemporalColumns(temporalText, "max")
	for _, c := range typedTemporalColumns {
		if !strings.Contains(typed, c) {
			t.Errorf("typed storage does not read %s", c)
		}
		if strings.Contains(text, c) {
			t.Errorf("text storage reads the dropped column %s", c)
		}
	}
	// The scan targets stay the same: three expressions per list.
	for _, list := range []string{
		propertyTemporalColumns(temporalTyped), propertyTemporalColumns(temporalText),
		rangeTemporalColumns(temporalTyped, "min"), rangeTemporalColumns(temporalText, "max"),
	} {
		if n := strings.Count(list, ",") + 1; n != 3 {
			t.Errorf("%q has %d expressions, want 3", list, n)
		}
	}
}

// Without a storage on the context the Property and Range readers fail
// instead of guessing the columns.
func TestTemporalStorageMissingFromContext(t *testing.T) {
	if _, err := temporalStorageFrom(context.Background()); !errors.Is(err, ErrUnknownTemporalStorage) {
		t.Fatalf("temporalStorageFrom(no storage) error = %v, want ErrUnknownTemporalStorage", err)
	}
	q := &pgqtest.Querier{T: t}
	for name, fill := range map[string]func(context.Context) error{
		"Property": func(ctx context.Context) error { return fillPropertyElement(ctx, q, 7, map[string]any{}) },
		"Range":    func(ctx context.Context) error { return fillRangeElement(ctx, q, 7, map[string]any{}) },
	} {
		if err := fill(context.Background()); !errors.Is(err, ErrUnknownTemporalStorage) {
			t.Errorf("%s without storage: error = %v, want ErrUnknownTemporalStorage", name, err)
		}
	}
	s, err := temporalStorageFrom(withTemporalStorage(context.Background(), temporalText))
	if err != nil || s != temporalText {
		t.Errorf("temporalStorageFrom = %d, %v; want temporalText", s, err)
	}
}

// countingQuerier counts the queries that reach the scripted querier.
type countingQuerier struct {
	*pgqtest.Querier
	n int
}

func (c *countingQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	c.n++
	return c.Querier.QueryRow(ctx, sql, args...)
}

func markerRules(version string, markerErr error) []pgqtest.Rule {
	return []pgqtest.Rule{
		{Match: "information_schema.tables", Rows: [][]any{{true}}},
		{Match: "FROM basyxsystem", Rows: [][]any{{version, "clean"}}, Err: markerErr},
	}
}

// The marker is read once per Deriver, and a failed read is retried on the
// next commit rather than cached.
func TestSchemaStorageReadsTheMarkerOnce(t *testing.T) {
	ctx := context.Background()
	var c schemaStorage

	failing := &countingQuerier{Querier: &pgqtest.Querier{T: t, Rules: markerRules("v1.2.4", errors.New("connection reset"))}}
	if _, err := c.get(ctx, failing); err == nil {
		t.Fatal("get with a failing marker read: want an error")
	}

	q := &countingQuerier{Querier: &pgqtest.Querier{T: t, Rules: markerRules("v1.2.4", nil)}}
	for range 3 {
		s, err := c.get(ctx, q)
		if err != nil || s != temporalText {
			t.Fatalf("get = %d, %v; want temporalText", s, err)
		}
	}
	if q.n != 2 { // the existence check and the marker, once
		t.Errorf("marker queries = %d, want 2 (read once)", q.n)
	}

	var unknown schemaStorage
	bad := &countingQuerier{Querier: &pgqtest.Querier{T: t, Rules: markerRules("v1.2.5", nil)}}
	if _, err := unknown.get(ctx, bad); !errors.Is(err, ErrUnknownTemporalStorage) {
		t.Errorf("get on v1.2.5: error = %v, want ErrUnknownTemporalStorage", err)
	}
}

// recordingQuerier keeps the SQL of every query that reaches the scripted
// querier.
type recordingQuerier struct {
	*pgqtest.Querier
	sql []string
}

func (r *recordingQuerier) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	r.sql = append(r.sql, sql)
	return r.Querier.Query(ctx, sql, args...)
}

func (r *recordingQuerier) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	r.sql = append(r.sql, sql)
	return r.Querier.QueryRow(ctx, sql, args...)
}

// The production reader reads the schema marker and carries the storage to
// the Property reader, so readElement works without a storage on the
// caller's context. On v1.2.4 the value comes from value_text and no query
// names a dropped column. On v1.2.3 the typed columns are read. Removing
// withStorage from dbReader.readElement fails this test.
func TestDBReaderReadElementFollowsSchemaVersion(t *testing.T) {
	const value = "10:00:00+02:00"
	for _, tc := range []struct {
		version   string
		wantTyped bool
	}{
		{"v1.2.4", false},
		{"v1.2.3", true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			rules := append(markerRules(tc.version, nil), elementRules()...)
			rules = append(rules,
				pgqtest.Rule{Match: "SELECT id_short, category, model_type FROM submodel_element WHERE id",
					Rows: [][]any{{"T", nil, int(aastypes.ModelTypeProperty)}}},
				pgqtest.Rule{Match: propertyDetail,
					Rows: [][]any{{int(aastypes.DataTypeDefXSDTime), value, nil, nil, nil, nil, nil}}},
				pgqtest.Rule{Match: propertyValueID},
			)
			q := &recordingQuerier{Querier: &pgqtest.Querier{T: t, Rules: rules}}
			r := NewDeriver(false, nil).reader(q)

			elem, err := r.readElement(context.Background(), "7")
			if err != nil {
				t.Fatalf("readElement: %v", err)
			}
			prop, ok := elem.(aastypes.IProperty)
			if !ok || prop.Value() == nil || *prop.Value() != value {
				t.Fatalf("element = %#v, want a Property with value %q", elem, value)
			}

			var propertySQL string
			for _, sql := range q.sql {
				if strings.Contains(sql, "FROM property_element WHERE") {
					propertySQL = sql
				}
			}
			if propertySQL == "" {
				t.Fatal("no property_element query")
			}
			for _, c := range typedTemporalColumns[:3] {
				if got := strings.Contains(propertySQL, c); got != tc.wantTyped {
					t.Errorf("property query names %s = %v, want %v:\n%s", c, got, tc.wantTyped, propertySQL)
				}
			}
		})
	}
}
