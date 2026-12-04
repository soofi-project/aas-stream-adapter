package pgq

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
)

// fakeDriver answers every query by its text from a fixed table, so SQLTx
// is tested against real database/sql plumbing without a server.
type fakeDriver struct{ results map[string]fakeResult }

type fakeResult struct {
	cols []string
	rows [][]driver.Value
}

func (d fakeDriver) Open(string) (driver.Conn, error) { return fakeConn{d}, nil }

type fakeConn struct{ d fakeDriver }

func (c fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c fakeConn) Close() error                        { return nil }
func (c fakeConn) Begin() (driver.Tx, error)           { return fakeTx{}, nil }

func (c fakeConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	r, ok := c.d.results[query]
	if !ok {
		return nil, errors.New("unknown query " + query)
	}
	return &fakeRows{res: r}, nil
}

type fakeTx struct{}

func (fakeTx) Commit() error   { return nil }
func (fakeTx) Rollback() error { return nil }

type fakeRows struct {
	res fakeResult
	i   int
}

func (r *fakeRows) Columns() []string { return r.res.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.res.rows) {
		return io.EOF
	}
	copy(dest, r.res.rows[r.i])
	r.i++
	return nil
}

// fakeDrivers numbers the registrations: sql.Register panics on a reused
// name, and -count=N reruns each test in the same process.
var fakeDrivers atomic.Int64

func fakeTxFor(t *testing.T, results map[string]fakeResult) SQLTx {
	t.Helper()
	name := "pgq-fake-" + t.Name() + "-" + strconv.FormatInt(fakeDrivers.Add(1), 10)
	sql.Register(name, fakeDriver{results: results})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return SQLTx{Tx: tx}
}

// A missing row is pgx.ErrNoRows, which the derivers test for, not
// database/sql's own sentinel.
func TestSQLTxQueryRowMapsNoRows(t *testing.T) {
	q := fakeTxFor(t, map[string]fakeResult{
		"none": {cols: []string{"id"}},
		"one":  {cols: []string{"id"}, rows: [][]driver.Value{{"7"}}},
	})
	var id string
	if err := q.QueryRow(context.Background(), "none").Scan(&id); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("err = %v, want pgx.ErrNoRows", err)
	}
	if err := q.QueryRow(context.Background(), "one").Scan(&id); err != nil || id != "7" {
		t.Fatalf("id = %q, err = %v; want 7", id, err)
	}
}

// A failed Scan stops the iteration and is what Err reports, as pgx.Rows
// does, so a loop that only checks Err after Next cannot miss it.
func TestSQLTxRowsScanErrorIsSticky(t *testing.T) {
	q := fakeTxFor(t, map[string]fakeResult{
		"q": {cols: []string{"n"}, rows: [][]driver.Value{{"x"}, {"2"}}},
	})
	rows, err := q.Query(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no first row")
	}
	var n int64
	scanErr := rows.Scan(&n)
	if scanErr == nil {
		t.Fatal("scanning \"x\" into an int64 succeeded")
	}
	if rows.Next() {
		t.Error("Next after a failed Scan = true, want false")
	}
	if !errors.Is(rows.Err(), scanErr) {
		t.Errorf("Err = %v, want the Scan error %v", rows.Err(), scanErr)
	}
}

// Rows iterate in order, and Values returns one value per column.
func TestSQLTxRowsIterateAndValues(t *testing.T) {
	q := fakeTxFor(t, map[string]fakeResult{
		"q": {cols: []string{"id", "sm"}, rows: [][]driver.Value{{"1", "a"}, {"2", "b"}}},
		"v": {cols: []string{"id", "flag"}, rows: [][]driver.Value{{int64(5), true}}},
	})
	rows, err := q.Query(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id, sm string
		if err := rows.Scan(&id, &sm); err != nil {
			t.Fatal(err)
		}
		got = append(got, id+sm)
	}
	rows.Close()
	if err := rows.Err(); err != nil || !slices.Equal(got, []string{"1a", "2b"}) {
		t.Fatalf("rows = %v, err = %v; want [1a 2b]", got, err)
	}

	rows, err = q.Query(context.Background(), "v")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no row")
	}
	vals, err := rows.Values()
	if err != nil || len(vals) != 2 || vals[0] != int64(5) || vals[1] != true {
		t.Fatalf("Values = %v, err = %v; want [5 true]", vals, err)
	}
}

// SQL hands BaSyx' read functions the very transaction.
func TestSQLTxSQLReturnsTheTransaction(t *testing.T) {
	q := fakeTxFor(t, map[string]fakeResult{})
	if q.SQL() != q.Tx {
		t.Fatal("SQL() is not the wrapped transaction")
	}
}
