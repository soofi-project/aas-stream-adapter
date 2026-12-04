package replica

import (
	"context"
	"errors"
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
	// types holds each column's SQL type as format_type renders it, for
	// casting a WAL value the way the column would store it (unchanged.go).
	types map[string]string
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
			if _, err := exec(ctx, conn, "TRUNCATE "+quoteList(tables), nil); err != nil {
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
	var (
		sql    string
		params [][]byte
		err    error
		what   string
	)
	switch ch.Type {
	case cdc.Insert:
		sql, params, err = buildInsert(ch.Table, m, ch)
		what = "an INSERT met a row already under its key"
	case cdc.Update:
		sql, params, err = buildUpdate(ch.Table, m, ch)
		what = "an UPDATE found no row under its key"
	case cdc.Delete:
		sql, params, err = buildDelete(ch.Table, m, ch.Columns)
		what = "a DELETE found no row under its key"
	default:
		return fmt.Errorf("replica: unknown change type %q on %s", ch.Type, ch.Table)
	}
	if err != nil {
		return err
	}
	tag, err := exec(ctx, conn, sql, params)
	if err != nil {
		return fmt.Errorf("replica: apply %c on %s: %w", ch.Type, ch.Table, err)
	}
	// The engine applies each commit exactly once, and the replication role
	// turns cascades off, so every change meets exactly the row the primary's
	// did. Anything else means the replica missed or doubled an earlier change.
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("replica: %s: %s: %w", ch.Table, what, ErrDiverged)
	}
	return nil
}

// ErrDiverged reports that a change did not meet the row the primary's did.
// Carrying on would publish wrong content from then on.
var ErrDiverged = errors.New("the replica has diverged from the primary and needs a re-seed")

// buildInsert returns an INSERT … ON CONFLICT (pk) DO NOTHING for ch, so a row
// already under the key shows as zero rows affected rather than as an error
// halfway through the statement.
func buildInsert(table string, m *tableMeta, ch cdc.Change) (string, [][]byte, error) {
	var cols []string
	var params [][]byte
	for _, name := range sortedKeys(ch.States) {
		if !m.cols[name] {
			return "", nil, unknownColumn(table, name)
		}
		switch ch.States[name] {
		case cdc.ColumnUnchanged:
			return "", nil, fmt.Errorf("replica: %s: an INSERT marks column %s as unchanged", table, name)
		case cdc.ColumnNull:
			params = append(params, nil)
		default:
			params = append(params, ch.Columns[name])
		}
		cols = append(cols, name)
	}
	for _, k := range m.pk {
		if st, ok := ch.States[k]; !ok || st != cdc.ColumnValue {
			return "", nil, fmt.Errorf("replica: %s: primary key column %s missing from the tuple", table, k)
		}
	}
	placeholders := make([]string, len(cols))
	for i := range cols {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (%s) DO NOTHING",
		pgx.Identifier{table}.Sanitize(), quoteList(cols), strings.Join(placeholders, ", "), quoteList(m.pk)), params, nil
}

// buildUpdate returns an UPDATE of the row under the old key that sets every
// column the new tuple carries. Columns whose state is ColumnUnchanged (TOAST
// values pgoutput leaves out) are not set, so the replica keeps its own.
//
// The row is updated in place even when the key changes: the new tuple holds
// every column but the unchanged ones, and those live only in the old row.
// The old key is taken from the old tuple where pgoutput sent one (a key
// change, or REPLICA IDENTITY FULL), from the new tuple otherwise.
func buildUpdate(table string, m *tableMeta, ch cdc.Change) (string, [][]byte, error) {
	var set []string
	var params [][]byte
	for _, name := range sortedKeys(ch.States) {
		if !m.cols[name] {
			return "", nil, unknownColumn(table, name)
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
		if st, ok := ch.States[k]; !ok || st != cdc.ColumnValue {
			return "", nil, fmt.Errorf("replica: %s: primary key column %s missing from the tuple", table, k)
		}
		v, ok := ch.OldColumns[k]
		if !ok {
			v = ch.Columns[k]
		}
		params = append(params, v)
		where[i] = fmt.Sprintf("%s = $%d", pgx.Identifier{k}.Sanitize(), len(params))
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s", pgx.Identifier{table}.Sanitize(),
		strings.Join(set, ", "), strings.Join(where, " AND ")), params, nil
}

func unknownColumn(table, name string) error {
	return fmt.Errorf("replica: %s.%s is in the WAL but not in the replica — "+
		"the replica's schema is not the primary's", table, name)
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
		SELECT a.attname, format_type(a.atttypid, a.atttypmod),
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
	m = &tableMeta{cols: make(map[string]bool, len(res.Rows)), types: make(map[string]string, len(res.Rows))}
	pkPos := map[int]string{}
	for _, r := range res.Rows {
		name := string(r[0])
		m.cols[name] = true
		m.types[name] = string(r[1])
		var pos int
		fmt.Sscan(string(r[2]), &pos)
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

func exec(ctx context.Context, conn *pgconn.PgConn, sql string, params [][]byte) (pgconn.CommandTag, error) {
	res := conn.ExecParams(ctx, sql, params, nil, nil, nil).Read()
	return res.CommandTag, res.Err
}

func sortedKeys[V any](m map[string]V) []string {
	// Sorted so the statement text is stable for the same column set.
	return slices.Sorted(maps.Keys(m))
}
