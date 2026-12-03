//go:build integration

package submodel

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// BaSyx Go stores every numeric Property value in property_element.value_num,
// which is `NUMERIC` — an exact decimal of arbitrary precision.
//
// The reconstruction used to scan that into a *float64 and render it with
// fmt.Sprintf("%v"). Both halves were wrong, and both produced events a
// conformant consumer must reject:
//
//   - float64 is not an exact decimal, so a value carrying more precision than
//     a float64 holds came back altered.
//   - Go's default float formatting switches to scientific notation above ~1e6,
//     so an xs:long of 1000001 was emitted as "1.000001e+06". That is not a
//     valid lexical form for xs:long, xs:int or xs:integer — and BaSyx Go's own
//     REST API returns "1000001" for the very same element, so the divergence
//     was the adapter's alone.
//
// It surfaced in the commit-to-broker latency run, whose probe values cross 1e6
// by construction (session*1_000_000 + seq): the harness refused to parse the
// event's value as an integer and aborted the arm. Nothing else in the suite
// wrote a numeric that large, which is why it survived until then.
//
// The fix casts in SQL (value_num::text). PostgreSQL's own numeric output is
// exact and plain-decimal, so the formatting question does not arise in Go at
// all. This test pins the lexical form rather than the numeric value: the point
// is what the string looks like.
func TestReconstruct_NumericLexicalForm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pool, err := pgxpool.New(ctx, itest.StartBasyxGoSchema(ctx, t))
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	seedNullableRows(ctx, t, pool)
	ctx = storageContext(ctx, t, pool, 0)

	// value_type 7 is what the nullable-schema fixture already uses for its
	// Properties; the lexical defect is independent of which numeric type it is.
	cases := []struct {
		name  string
		id    int64
		store string
		want  string
	}{
		{"above the scientific-notation threshold", 20, "1000001", "1000001"},
		{"a probe value from the latency run", 21, "10000500", "10000500"},
		{"large enough to lose precision in a float64", 22, "9007199254740993", "9007199254740993"},
		{"exact decimal fraction", 23, "0.1", "0.1"},
		{"trailing precision the numeric column keeps", 24, "1.500", "1.500"},
	}
	for _, c := range cases {
		if _, err := pool.Exec(ctx, `
			INSERT INTO submodel_element
				(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
			VALUES ($1, 1, $1, NULL, NULL, $2, NULL, 11, $3)`,
			c.id, c.name, c.name); err != nil {
			t.Fatalf("insert element %d: %v", c.id, err)
		}
		if _, err := pool.Exec(ctx,
			`INSERT INTO property_element (id, value_type, value_num) VALUES ($1, 7, $2::numeric)`,
			c.id, c.store); err != nil {
			t.Fatalf("insert property %d: %v", c.id, err)
		}
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			elem := map[string]any{}
			if err := fillPropertyElement(ctx, pool, c.id, elem); err != nil {
				t.Fatalf("fillPropertyElement: %v", err)
			}
			got, ok := elem["value"].(string)
			if !ok {
				t.Fatalf("value is %T (%v), want a string", elem["value"], elem["value"])
			}
			if got != c.want {
				t.Errorf("value = %q, want %q — the event's lexical form must match what "+
					"BaSyx Go's own API returns, or a conformant consumer rejects it", got, c.want)
			}
		})
	}
}
