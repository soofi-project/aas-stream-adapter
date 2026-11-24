// Package pgqtest is a scripted pgq.Querier for unit tests of the PostgreSQL
// reconstruction, so a read error can be injected at one specific query
// without a database.
package pgqtest

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Rule answers every query whose SQL contains Match. SQL and Match are both
// compared with runs of whitespace collapsed to one space, so a pattern may
// span the line breaks of a multi-line query.
type Rule struct {
	Match string
	// Err is returned by Query, or by Scan for a QueryRow; pgx reports a
	// failed single-row query from Scan, not from QueryRow.
	Err error
	// Rows are the result rows. A QueryRow with no rows scans pgx.ErrNoRows.
	Rows [][]any
	// ScanErr fails the Scan of the row with that index.
	ScanErr map[int]error
	// IterErr is what Rows.Err reports once iteration ends.
	IterErr error
}

// Querier answers each query from the one Rule that matches it. A query that
// matches no rule, or more than one, fails the test: with substring matching
// and table names that are prefixes of each other, a silently wrong match
// would let an error-path test pass for the wrong reason.
type Querier struct {
	T     testing.TB
	Rules []Rule
}

func normalize(s string) string { return strings.Join(strings.Fields(s), " ") }

func (q *Querier) rule(sql string) (Rule, bool) {
	q.T.Helper()
	n := normalize(sql)
	var hits []Rule
	for _, r := range q.Rules {
		if strings.Contains(n, normalize(r.Match)) {
			hits = append(hits, r)
		}
	}
	if len(hits) != 1 {
		q.T.Errorf("pgqtest: %d rules match query %q", len(hits), n)
		return Rule{}, false
	}
	return hits[0], true
}

func (q *Querier) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	q.T.Helper()
	r, ok := q.rule(sql)
	if !ok {
		return nil, fmt.Errorf("pgqtest: no unique rule for %q", normalize(sql))
	}
	if r.Err != nil {
		return nil, r.Err
	}
	return &rows{rule: r, pos: -1}, nil
}

func (q *Querier) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	q.T.Helper()
	r, ok := q.rule(sql)
	if !ok {
		return row{err: fmt.Errorf("pgqtest: no unique rule for %q", normalize(sql))}
	}
	if r.Err != nil {
		return row{err: r.Err}
	}
	if len(r.Rows) == 0 {
		return row{err: pgx.ErrNoRows}
	}
	if err := r.ScanErr[0]; err != nil {
		return row{err: err}
	}
	return row{vals: r.Rows[0]}
}

type row struct {
	vals []any
	err  error
}

func (r row) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return assign(r.vals, dest)
}

// rows implements the pgx.Rows methods the reconstruction calls; the
// embedded nil interface makes any other call panic rather than pass.
type rows struct {
	pgx.Rows
	rule   Rule
	pos    int
	closed bool
}

func (r *rows) Next() bool {
	if r.closed {
		return false
	}
	r.pos++
	if r.pos >= len(r.rule.Rows) {
		r.closed = true
		return false
	}
	return true
}

func (r *rows) Scan(dest ...any) error {
	if err := r.rule.ScanErr[r.pos]; err != nil {
		return err
	}
	return assign(r.rule.Rows[r.pos], dest)
}

func (r *rows) Close() { r.closed = true }

func (r *rows) Err() error {
	if r.closed && r.pos >= len(r.rule.Rows) {
		return r.rule.IterErr
	}
	return nil
}

// assign copies vals into the scan targets. A nil value (SQL NULL) sets a
// pointer target to nil and fails on any other target; a non-pointer value
// scanned into a pointer target is stored behind a new pointer.
func assign(vals, dest []any) error {
	if len(vals) != len(dest) {
		return fmt.Errorf("pgqtest: %d values for %d scan targets", len(vals), len(dest))
	}
	for i, v := range vals {
		target := reflect.ValueOf(dest[i]).Elem()
		if v == nil {
			// pgx refuses NULL into a target that cannot hold it; so must
			// the fake, or a nullable column scanned into an int passes here.
			switch target.Kind() {
			case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
				target.Set(reflect.Zero(target.Type()))
				continue
			}
			return fmt.Errorf("pgqtest: cannot scan NULL into %s", target.Type())
		}
		val := reflect.ValueOf(v)
		if target.Kind() == reflect.Pointer && val.Kind() != reflect.Pointer {
			elem, err := convert(val, target.Type().Elem())
			if err != nil {
				return err
			}
			p := reflect.New(target.Type().Elem())
			p.Elem().Set(elem)
			target.Set(p)
			continue
		}
		conv, err := convert(val, target.Type())
		if err != nil {
			return err
		}
		target.Set(conv)
	}
	return nil
}

// convert allows the same type, or one number type into another. Anything
// else is an error rather than reflect's conversion, which would turn an int
// into a one-rune string or panic.
func convert(val reflect.Value, to reflect.Type) (reflect.Value, error) {
	if val.Type() == to {
		return val, nil
	}
	if isNumber(val.Kind()) && isNumber(to.Kind()) {
		return val.Convert(to), nil
	}
	return reflect.Value{}, fmt.Errorf("pgqtest: cannot scan %s into %s", val.Type(), to)
}

func isNumber(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
}
