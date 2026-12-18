//go:build integration

package replica

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// upd builds an UPDATE of row id of the probe table, the way pgoutput hands
// it over: every column as text, NULLs and TOAST-unchanged values by state.
func upd(id string, vals map[string]*string) cdc.Change {
	ch := cdc.Change{Type: cdc.Update, Table: "probe_content",
		Columns: map[string][]byte{"id": []byte(id)},
		States:  map[string]cdc.ColumnState{"id": cdc.ColumnValue}}
	for k, v := range vals {
		switch {
		case v == nil:
			ch.States[k] = cdc.ColumnNull
		case *v == "\x00toast":
			ch.States[k] = cdc.ColumnUnchanged
		default:
			ch.States[k] = cdc.ColumnValue
			ch.Columns[k] = []byte(*v)
		}
	}
	return ch
}

func sp(s string) *string { return &s }

// TestUnchangedComparesWithTheReplica runs Unchanged against a real table and
// checks each unchanged-content rule against what the database would store.
func TestUnchangedComparesWithTheReplica(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	pgc := itest.StartPostgres(ctx, t)
	setup, err := pgxpool.New(ctx, pgc.QueryURI)
	must(t, err)
	_, err = setup.Exec(ctx, `
CREATE TABLE probe_content (
  id bigint PRIMARY KEY,
  value_num numeric,
  value_text text,
  data jsonb,
  qualifiers_payload jsonb,
  value_float float8,
  value_ts timestamptz,
  value_bytes bytea,
  db_updated_at timestamptz,
  administration_updated_at timestamptz);
INSERT INTO probe_content VALUES
  (1, 87.5, 'a', '{"a": 1, "b": 2}', NULL, 0.1234567890123456, '2026-12-03 20:00:00+00', '\x0102', '2026-12-03 20:00:00+00', NULL),
  (2, 1.0, NULL, NULL, '[{"type": "q"}]', NULL, '2026-12-01 00:00:00+00', '\x0203', '2026-12-03 20:00:00+00', NULL);
-- A role default that would render two different floats alike; the
-- replica pool's own session setting must win over it.
ALTER ROLE CURRENT_USER SET extra_float_digits = -15;`)
	must(t, err)
	setup.Close()
	// The replica's own pool, with its session settings.
	pool, err := OpenPool(ctx, pgc.QueryURI)
	must(t, err)
	t.Cleanup(pool.Close)

	conn, err := pool.Acquire(ctx)
	must(t, err)
	defer conn.Release()
	a := NewApplier()

	cases := []struct {
		name      string
		changes   []cdc.Change
		unchanged []int
	}{
		{"same value, new db_updated_at (S7)", []cdc.Change{
			upd("1", map[string]*string{"value_num": sp("87.5"), "value_text": sp("a"), "data": sp(`{"a": 1, "b": 2}`),
				"db_updated_at": sp("2026-12-03 21:00:00+00"), "administration_updated_at": sp("2026-12-03 21:00:00+00")}),
		}, []int{0}},
		{"jsonb key order is not content", []cdc.Change{
			upd("1", map[string]*string{"data": sp(`{"b": 2, "a": 1}`)}),
		}, []int{0}},
		{"payload lists: NULL, null, [] and {} are all unset, an entry is content", []cdc.Change{
			upd("1", map[string]*string{"qualifiers_payload": sp("[]")}),
			upd("2", map[string]*string{"qualifiers_payload": sp("[]")}),
		}, []int{0}},
		{"a non-payload jsonb keeps null and [] apart", []cdc.Change{
			upd("2", map[string]*string{"data": sp("[]")}),
		}, nil},
		{"numeric scale is content (1.0 vs 1.00)", []cdc.Change{
			upd("2", map[string]*string{"value_num": sp("1.00")}),
		}, nil},
		{"a new value is content", []cdc.Change{
			upd("1", map[string]*string{"value_num": sp("87.6")}),
		}, nil},
		{"NULL to NULL is unchanged, NULL to a value is not", []cdc.Change{
			upd("2", map[string]*string{"value_text": nil}),
			upd("1", map[string]*string{"value_text": nil}),
		}, []int{0}},
		{"TOAST-unchanged and bookkeeping only", []cdc.Change{
			upd("1", map[string]*string{"data": sp("\x00toast"), "db_updated_at": sp("2026-12-04 00:00:00+00")}),
		}, []int{0}},
		{"a row touched twice counts as changed, even when it nets out", []cdc.Change{
			upd("1", map[string]*string{"value_text": sp("b")}),
			upd("1", map[string]*string{"value_text": sp("a")}),
			upd("2", map[string]*string{"value_num": sp("1.0")}),
		}, []int{2}},
		{"a key change counts as changed", []cdc.Change{
			func() cdc.Change {
				c := upd("3", map[string]*string{"value_num": sp("87.5")})
				c.OldColumns = map[string][]byte{"id": []byte("1")}
				return c
			}(),
		}, nil},
		{"a row the replica lacks counts as changed (Apply reports the divergence)", []cdc.Change{
			upd("99", map[string]*string{"value_num": sp("1")}),
		}, nil},
		{"float8: the same value and NULL to NULL are unchanged", []cdc.Change{
			upd("1", map[string]*string{"value_float": sp("0.1234567890123456")}),
			upd("2", map[string]*string{"value_float": nil}),
		}, []int{0, 1}},
		{"float8: a change in the 16th digit is a change", []cdc.Change{
			upd("1", map[string]*string{"value_float": sp("0.1234567890123457")}),
		}, nil},
		{"timestamptz: the same instant in another offset is unchanged, another instant is not", []cdc.Change{
			upd("1", map[string]*string{"value_ts": sp("2026-12-03 21:00:00+01")}),
			upd("2", map[string]*string{"value_ts": sp("2026-12-03 20:00:00+00")}),
		}, []int{0}},
		{"bytea: same bytes unchanged, other bytes a change", []cdc.Change{
			upd("1", map[string]*string{"value_bytes": sp(`\x0102`)}),
			upd("2", map[string]*string{"value_bytes": sp(`\x01`)}),
		}, []int{0}},
		{"inserts, deletes and excluded tables are never judged unchanged", []cdc.Change{
			{Type: cdc.Insert, Table: "probe_content", Columns: map[string][]byte{"id": []byte("5")}, States: map[string]cdc.ColumnState{"id": cdc.ColumnValue}},
			{Type: cdc.Delete, Table: "probe_content", Columns: map[string][]byte{"id": []byte("2")}, States: map[string]cdc.ColumnState{"id": cdc.ColumnValue}},
			{Type: cdc.Update, Table: "resource_revision", Columns: map[string][]byte{"kind": []byte("x")}, States: map[string]cdc.ColumnState{"kind": cdc.ColumnValue}},
		}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := a.Unchanged(ctx, conn.Conn().PgConn(), tc.changes)
			must(t, err)
			want := map[int]bool{}
			for _, i := range tc.unchanged {
				want[i] = true
			}
			if len(got) != len(want) {
				t.Fatalf("unchanged = %v, want %v", got, want)
			}
			for i := range want {
				if !got[i] {
					t.Fatalf("unchanged = %v, want %v", got, want)
				}
			}
		})
	}
}
