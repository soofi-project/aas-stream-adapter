package replica

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// Applier writes WAL changes into the replica, one statement per change,
// without knowing anything about BaSyx' schema beyond each table's primary
// key and column names. It runs on a connection under the replication role
// (OpenPool), inside the caller's transaction.
//
// Values are sent exactly as pgoutput delivered them: as text, with no type
// OID, so PostgreSQL parses each one with the target column's own input
// function — what a literal in a hand-written INSERT would get. No Go-side
// type mapping can then disagree with the database about a bytea, a jsonb, a
// timestamp or an enum.
type Applier struct {
	mu   sync.Mutex
	meta map[string]*tableMeta
}

// NewApplier returns an Applier with an empty catalogue cache.
func NewApplier() *Applier {
	return &Applier{meta: make(map[string]*tableMeta)}
}

type tableMeta struct {
	pk   []string
	cols map[string]bool
}

// Apply writes changes to the replica in order.
//
// Changes on excluded tables are skipped (they are not published, so they
// only appear if an operator widened the publication by hand). A change on a
// table the replica does not have, or with a column it does not have, is an
// error: the replica's schema is not the primary's.
func (a *Applier) Apply(ctx context.Context, conn *pgconn.PgConn, changes []cdc.Change) error {
	for i := 0; i < len(changes); i++ {
		ch := changes[i]
		if Excluded(ch.Table) {
			continue
		}
		if ch.Type == cdc.Truncate {
			// One TRUNCATE over several tables arrives as a run of Truncate
			// changes; truncating them in one statement is what keeps the
			// foreign keys between them satisfied without CASCADE.
			tables := []string{ch.Table}
			for i+1 < len(changes) && changes[i+1].Type == cdc.Truncate {
				i++
				if !Excluded(changes[i].Table) {
					tables = append(tables, changes[i].Table)
				}
			}
			if err := exec(ctx, conn, "TRUNCATE "+quoteList(tables), nil); err != nil {
				return fmt.Errorf("replica: apply truncate of %s: %w", strings.Join(tables, ", "), err)
			}
			continue
		}
		m, err := a.tableMeta(ctx, conn, ch.Table)
		if err != nil {
			return err
		}
		if err := applyChange(ctx, conn, m, ch); err != nil {
			return err
		}
	}
	return nil
}

func applyChange(ctx context.Context, conn *pgconn.PgConn, m *tableMeta, ch cdc.Change) error {
	switch ch.Type {
	case cdc.Insert, cdc.Update:
		if ch.Type == cdc.Update && ch.OldColumns != nil && keyChanged(m.pk, ch.OldColumns, ch.Columns) && hasUnchanged(ch) {
			// The values left out live only in the old row: move it to the new
			// key in place instead of deleting it.
			sql, params, err := buildKeyUpdate(ch.Table, m, ch)
			if err != nil {
				return err
			}
			res := conn.ExecParams(ctx, sql, params, nil, nil, nil).Read()
			if res.Err != nil {
				return fmt.Errorf("replica: apply key change on %s: %w", ch.Table, res.Err)
			}
			if res.CommandTag.RowsAffected() != 1 {
				return fmt.Errorf("replica: %s: a key-changing UPDATE with unchanged TOAST columns found no row "+
					"under the old key — the replica has diverged from the primary and needs a re-seed", ch.Table)
			}
			return nil
		}
		if ch.Type == cdc.Update && ch.OldColumns != nil && keyChanged(m.pk, ch.OldColumns, ch.Columns) {
			sql, params, err := buildDelete(ch.Table, m, ch.OldColumns)
			if err != nil {
				return err
			}
			if err := exec(ctx, conn, sql, params); err != nil {
				return fmt.Errorf("replica: apply delete of the old key in %s: %w", ch.Table, err)
			}
		}
		sql, params, guard, err := buildUpsert(ch.Table, m, ch)
		if err != nil {
			return err
		}
		if !guard {
			if err := exec(ctx, conn, sql, params); err != nil {
				return fmt.Errorf("replica: apply %c on %s: %w", ch.Type, ch.Table, err)
			}
			return nil
		}
		inserted, err := execReturningBool(ctx, conn, sql, params)
		if err != nil {
			return fmt.Errorf("replica: apply %c on %s: %w", ch.Type, ch.Table, err)
		}
		if inserted {
			// An UPDATE carried unchanged-TOAST markers, so the values it left
			// out live only in the replica's previous row — and there was none.
			// The row now holds defaults where the primary has data. That can
			// only mean the replica missed an earlier change; carrying on would
			// publish wrong content forever.
			return fmt.Errorf("replica: %s: an UPDATE with unchanged TOAST columns found no row to keep "+
				"them from — the replica has diverged from the primary and needs a re-seed", ch.Table)
		}
		return nil
	case cdc.Delete:
		sql, params, err := buildDelete(ch.Table, m, ch.Columns)
		if err != nil {
			return err
		}
		if err := exec(ctx, conn, sql, params); err != nil {
			return fmt.Errorf("replica: apply delete on %s: %w", ch.Table, err)
		}
		return nil
	default:
		return fmt.Errorf("replica: unknown change type %q on %s", ch.Type, ch.Table)
	}
}

// buildUpsert returns an INSERT … ON CONFLICT (pk) DO UPDATE for ch.
//
// Columns whose state is ColumnUnchanged are left out of both the column list
// and the SET list, so the replica keeps its value. guard reports whether any
// were left out; the statement then returns whether it inserted, which the
// caller treats as divergence.
func buildUpsert(table string, m *tableMeta, ch cdc.Change) (sql string, params [][]byte, guard bool, err error) {
	var cols []string
	for _, name := range sortedKeys(ch.States) {
		if !m.cols[name] {
			return "", nil, false, fmt.Errorf("replica: %s.%s is in the WAL but not in the replica — "+
				"the replica's schema is not the primary's", table, name)
		}
		switch ch.States[name] {
		case cdc.ColumnUnchanged:
			guard = true
			continue
		case cdc.ColumnNull:
			params = append(params, nil)
		default:
			params = append(params, ch.Columns[name])
		}
		cols = append(cols, name)
	}
	for _, k := range m.pk {
		if ch.States[k] != cdc.ColumnValue {
			return "", nil, false, fmt.Errorf("replica: %s: primary key column %s missing from the tuple", table, k)
		}
	}

	ident := pgx.Identifier{table}.Sanitize()
	placeholders := make([]string, len(cols))
	var set []string
	for i, c := range cols {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		if !slices.Contains(m.pk, c) {
			q := pgx.Identifier{c}.Sanitize()
			set = append(set, q+" = EXCLUDED."+q)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) ",
		ident, quoteList(cols), strings.Join(placeholders, ", "), quoteList(m.pk))
	if len(set) == 0 {
		b.WriteString("DO NOTHING")
		// Every non-key column is unchanged. DO NOTHING returns no row on
		// conflict, so the guard cannot run — and with no SET list there is
		// nothing the markers could have protected on an existing row.
		guard = false
	} else {
		b.WriteString("DO UPDATE SET " + strings.Join(set, ", "))
	}
	if guard {
		b.WriteString(" RETURNING (xmax = 0)")
	}
	return b.String(), params, guard, nil
}

// buildDelete returns a DELETE by primary key, taking the key's values from
// cols (the old tuple).
func buildDelete(table string, m *tableMeta, cols map[string][]byte) (string, [][]byte, error) {
	where := make([]string, len(m.pk))
	params := make([][]byte, len(m.pk))
	for i, k := range m.pk {
		v, ok := cols[k]
		if !ok {
			return "", nil, fmt.Errorf("replica: %s: the old tuple lacks primary key column %s", table, k)
		}
		where[i] = fmt.Sprintf("%s = $%d", pgx.Identifier{k}.Sanitize(), i+1)
		params[i] = v
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s", pgx.Identifier{table}.Sanitize(), strings.Join(where, " AND ")), params, nil
}

func keyChanged(pk []string, old, cur map[string][]byte) bool {
	for _, k := range pk {
		o, ok := old[k]
		if !ok {
			continue
		}
		if !bytes.Equal(o, cur[k]) {
			return true
		}
	}
	return false
}

// tableMeta reads (and caches) a table's columns and primary key from the
// replica's catalogue. The key comes from the catalogue rather than from the
// relation message: under REPLICA IDENTITY FULL pgoutput flags every column as
// key, which would turn every upsert into a match on the whole row.
func (a *Applier) tableMeta(ctx context.Context, conn *pgconn.PgConn, table string) (*tableMeta, error) {
	a.mu.Lock()
	m, ok := a.meta[table]
	a.mu.Unlock()
	if ok {
		return m, nil
	}
	res := conn.ExecParams(ctx, `
		SELECT a.attname,
		       COALESCE((SELECT k.ord
		                 FROM pg_index i, unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
		                 WHERE i.indrelid = a.attrelid AND i.indisprimary AND k.attnum = a.attnum), 0)
		FROM pg_attribute a
		WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`,
		[][]byte{[]byte(pgx.Identifier{table}.Sanitize())}, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, fmt.Errorf("replica: read catalogue of %s: %w", table, res.Err)
	}
	if len(res.Rows) == 0 {
		return nil, fmt.Errorf("replica: table %s is in the WAL but not in the replica — "+
			"the replica's schema is not the primary's", table)
	}
	m = &tableMeta{cols: make(map[string]bool, len(res.Rows))}
	pkPos := map[int]string{}
	for _, r := range res.Rows {
		name := string(r[0])
		m.cols[name] = true
		var pos int
		fmt.Sscan(string(r[1]), &pos)
		if pos > 0 {
			pkPos[pos] = name
		}
	}
	for i := 1; i <= len(pkPos); i++ {
		m.pk = append(m.pk, pkPos[i])
	}
	if len(m.pk) == 0 {
		return nil, fmt.Errorf("replica: table %s has no primary key; the generic apply needs one", table)
	}
	a.mu.Lock()
	a.meta[table] = m
	a.mu.Unlock()
	return m, nil
}

func exec(ctx context.Context, conn *pgconn.PgConn, sql string, params [][]byte) error {
	return conn.ExecParams(ctx, sql, params, nil, nil, nil).Read().Err
}

func execReturningBool(ctx context.Context, conn *pgconn.PgConn, sql string, params [][]byte) (bool, error) {
	res := conn.ExecParams(ctx, sql, params, nil, nil, nil).Read()
	if res.Err != nil {
		return false, res.Err
	}
	if len(res.Rows) == 0 {
		return false, nil
	}
	return string(res.Rows[0][0]) == "t", nil
}

func sortedKeys[V any](m map[string]V) []string {
	// Sorted so the statement text is stable for the same column set.
	return slices.Sorted(maps.Keys(m))
}

func hasUnchanged(ch cdc.Change) bool {
	for _, st := range ch.States {
		if st == cdc.ColumnUnchanged {
			return true
		}
	}
	return false
}

// buildKeyUpdate returns an UPDATE that moves the row under the old key to
// the new tuple, setting every column that is not unchanged.
func buildKeyUpdate(table string, m *tableMeta, ch cdc.Change) (string, [][]byte, error) {
	var set []string
	var params [][]byte
	for _, name := range sortedKeys(ch.States) {
		if !m.cols[name] {
			return "", nil, fmt.Errorf("replica: %s.%s is in the WAL but not in the replica — "+
				"the replica's schema is not the primary's", table, name)
		}
		switch ch.States[name] {
		case cdc.ColumnUnchanged:
			continue
		case cdc.ColumnNull:
			params = append(params, nil)
		default:
			params = append(params, ch.Columns[name])
		}
		set = append(set, fmt.Sprintf("%s = $%d", pgx.Identifier{name}.Sanitize(), len(params)))
	}
	where := make([]string, len(m.pk))
	for i, k := range m.pk {
		v, ok := ch.OldColumns[k]
		if !ok {
			return "", nil, fmt.Errorf("replica: %s: the old tuple lacks primary key column %s", table, k)
		}
		params = append(params, v)
		where[i] = fmt.Sprintf("%s = $%d", pgx.Identifier{k}.Sanitize(), len(params))
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s", pgx.Identifier{table}.Sanitize(),
		strings.Join(set, ", "), strings.Join(where, " AND ")), params, nil
}
