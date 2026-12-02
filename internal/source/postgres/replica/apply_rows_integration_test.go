//go:build integration

package replica

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// row builds a change from column=value pairs; a nil value is NULL, the
// sentinel unchanged an unchanged-TOAST marker.
func row(ct cdc.ChangeType, table string, kv map[string]any) cdc.Change {
	ch := cdc.Change{Type: ct, Table: table, Columns: map[string][]byte{}, States: map[string]cdc.ColumnState{}}
	for k, v := range kv {
		switch v := v.(type) {
		case nil:
			ch.States[k] = cdc.ColumnNull
		case unchangedMarker:
			ch.States[k] = cdc.ColumnUnchanged
		case string:
			ch.States[k] = cdc.ColumnValue
			ch.Columns[k] = []byte(v)
		}
	}
	return ch
}

type unchangedMarker struct{}

var unchanged = unchangedMarker{}

// applyHarness runs Apply in its own replica transaction, as the engine does,
// committing on success and rolling back on error.
type applyHarness struct {
	t    *testing.T
	pool *pgxpool.Pool
	a    *Applier
}

func (h applyHarness) apply(ctx context.Context, changes ...cdc.Change) error {
	h.t.Helper()
	conn, err := h.pool.Acquire(ctx)
	must(h.t, err)
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	must(h.t, err)
	defer tx.Rollback(context.Background())
	if err := h.a.Apply(ctx, conn.Conn().PgConn(), changes); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (h applyHarness) query(ctx context.Context, sql string) string {
	h.t.Helper()
	var s string
	must(h.t, h.pool.QueryRow(ctx, sql).Scan(&s))
	return s
}

func startApplyHarness(ctx context.Context, t *testing.T) applyHarness {
	t.Helper()
	conns := itest.StartPostgres(ctx, t)
	pool, err := OpenPool(ctx, conns.QueryURI)
	must(t, err)
	t.Cleanup(pool.Close)
	for _, stmt := range []string{
		`CREATE TABLE parent (id INT PRIMARY KEY, v TEXT, n INT)`,
		`CREATE TABLE child (id INT PRIMARY KEY, parent_id INT REFERENCES parent (id))`,
		`CREATE TABLE event_outbox (id INT PRIMARY KEY)`, // excluded from the apply
		`INSERT INTO parent VALUES (1, 'a', 1)`,
		`INSERT INTO child VALUES (10, 1)`,
	} {
		_, err := pool.Exec(ctx, stmt)
		must(t, err)
	}
	return applyHarness{t: t, pool: pool, a: NewApplier()}
}

// Every change that meets the row the primary's did applies; every change
// that does not is divergence, whichever of the three statements it is.
func TestApplyDetectsDivergence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	h := startApplyHarness(ctx, t)

	diverged := []struct {
		name string
		ch   cdc.Change
	}{
		{"insert onto an existing row", row(cdc.Insert, "parent", map[string]any{"id": "1", "v": "x", "n": "1"})},
		{"update of a missing row", row(cdc.Update, "parent", map[string]any{"id": "99", "v": "x", "n": "1"})},
		{"update of a missing row, TOAST column unchanged", row(cdc.Update, "parent", map[string]any{"id": "99", "v": unchanged, "n": "1"})},
		{"update of a missing row, every non-key column unchanged", row(cdc.Update, "parent", map[string]any{"id": "99", "v": unchanged, "n": unchanged})},
		{"key change of a missing row", func() cdc.Change {
			ch := row(cdc.Update, "parent", map[string]any{"id": "97", "v": "x", "n": "1"})
			ch.OldColumns = map[string][]byte{"id": []byte("98")}
			return ch
		}()},
		{"delete of a missing row", row(cdc.Delete, "parent", map[string]any{"id": "99"})},
	}
	for _, c := range diverged {
		if err := h.apply(ctx, c.ch); !errors.Is(err, ErrDiverged) {
			t.Errorf("%s: err = %v, want ErrDiverged", c.name, err)
		}
	}
	// Nothing of the refused changes reached the replica.
	if got := h.query(ctx, `SELECT string_agg(id || ':' || v || ':' || n, ',' ORDER BY id) FROM parent`); got != "1:a:1" {
		t.Fatalf("parent after refused changes = %s, want 1:a:1", got)
	}

	// The same statements on rows that are there.
	keyChange := row(cdc.Update, "parent", map[string]any{"id": "3", "v": unchanged, "n": "3"})
	keyChange.OldColumns = map[string][]byte{"id": []byte("2")}
	must(t, h.apply(ctx,
		row(cdc.Insert, "parent", map[string]any{"id": "2", "v": "b", "n": "2"}),
		row(cdc.Update, "parent", map[string]any{"id": "1", "v": unchanged, "n": nil}),
		keyChange,
		row(cdc.Delete, "child", map[string]any{"id": "10", "parent_id": "1"}),
	))
	if got := h.query(ctx, `SELECT string_agg(id || ':' || v || ':' || coalesce(n::text, 'null'), ',' ORDER BY id) FROM parent`); got != "1:a:null,3:b:3" {
		t.Errorf("parent = %s, want 1:a:null,3:b:3 (unchanged values kept, key moved in place)", got)
	}
	if got := h.query(ctx, `SELECT count(*)::text FROM child`); got != "0" {
		t.Errorf("child rows = %s, want 0", got)
	}
}

// One TRUNCATE over tables linked by a foreign key arrives as a run of
// Truncate changes. The apply truncates the run in one statement, without the
// excluded tables, wherever in the run they stand.
func TestApplyTruncateRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	h := startApplyHarness(ctx, t)

	// Control: the foreign key makes a lone TRUNCATE of the parent fail, so
	// the runs below pass only if they become one statement.
	if err := h.apply(ctx, row(cdc.Truncate, "parent", nil)); err == nil {
		t.Fatal("a lone TRUNCATE of the referenced table succeeded; the test proves nothing")
	}

	refill := func() {
		_, err := h.pool.Exec(ctx, `INSERT INTO parent VALUES (1, 'a', 1) ON CONFLICT DO NOTHING;
			INSERT INTO child VALUES (10, 1) ON CONFLICT DO NOTHING; INSERT INTO event_outbox VALUES (1) ON CONFLICT DO NOTHING`)
		must(t, err)
	}
	for name, run := range map[string][]string{
		"excluded table first":  {"event_outbox", "parent", "child"},
		"excluded table inside": {"parent", "event_outbox", "child"},
		"excluded table last":   {"child", "parent", "event_outbox"},
	} {
		refill()
		var changes []cdc.Change
		for _, tbl := range run {
			changes = append(changes, row(cdc.Truncate, tbl, nil))
		}
		if err := h.apply(ctx, changes...); err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got := h.query(ctx, `SELECT (SELECT count(*) FROM parent) || '/' || (SELECT count(*) FROM child) || '/' || (SELECT count(*) FROM event_outbox)`); got != "0/0/1" {
			t.Errorf("%s: parent/child/event_outbox rows = %s, want 0/0/1", name, got)
		}
	}
}
