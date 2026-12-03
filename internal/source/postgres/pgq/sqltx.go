package pgq

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// SQLTx makes a database/sql transaction a Querier.
//
// The replica engine reads event content through BaSyx Go's own read
// functions, which take a *sql.Tx. The derivers' remaining queries (owners,
// paths, surrogates) go through the same transaction, so every read of a
// commit sees one state and none of them has to run inside sql.Conn.Raw,
// where the *sql.Tx must not be touched.
//
// Rows are scanned by database/sql over the pgx driver: destinations must be
// what database/sql accepts (strings, integers, bools, byte slices, times,
// sql.Null*, sql.Scanner). A missing row is reported as pgx.ErrNoRows, which
// the derivers test for.
type SQLTx struct{ Tx *sql.Tx }

var _ Querier = SQLTx{}

// SQL returns the transaction, for BaSyx Go's read functions.
func (s SQLTx) SQL() *sql.Tx { return s.Tx }

// Query runs a query that returns rows.
func (s SQLTx) Query(ctx context.Context, query string, args ...any) (pgx.Rows, error) {
	rows, err := s.Tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return &sqlRows{rows: rows}, nil
}

// QueryRow runs a query that returns at most one row.
func (s SQLTx) QueryRow(ctx context.Context, query string, args ...any) pgx.Row {
	return sqlRow{row: s.Tx.QueryRowContext(ctx, query, args...)}
}

type sqlRow struct{ row *sql.Row }

func (r sqlRow) Scan(dest ...any) error { return noRows(r.row.Scan(dest...)) }

func noRows(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return pgx.ErrNoRows
	}
	return err
}

// sqlRows is the part of pgx.Rows the derivers use: Next, Scan, Err, Close,
// and Values. The pgx-only accessors return nothing.
type sqlRows struct {
	rows *sql.Rows
	err  error
}

func (r *sqlRows) Close()                                       { _ = r.rows.Close() }
func (r *sqlRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *sqlRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *sqlRows) RawValues() [][]byte                          { return nil }
func (r *sqlRows) Conn() *pgx.Conn                              { return nil }
func (r *sqlRows) TypeMap() *pgtype.Map                         { return nil }

func (r *sqlRows) Next() bool {
	if r.err != nil {
		return false
	}
	return r.rows.Next()
}

func (r *sqlRows) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.rows.Err()
}

func (r *sqlRows) Scan(dest ...any) error {
	if err := r.rows.Scan(dest...); err != nil {
		r.err = err
		return err
	}
	return nil
}

func (r *sqlRows) Values() ([]any, error) {
	cols, err := r.rows.Columns()
	if err != nil {
		return nil, err
	}
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := r.rows.Scan(ptrs...); err != nil {
		return nil, err
	}
	return vals, nil
}
