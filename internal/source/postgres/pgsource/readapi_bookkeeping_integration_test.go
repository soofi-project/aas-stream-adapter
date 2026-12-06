//go:build integration

package pgsource

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestReadAPIIgnoresBookkeepingColumns: the embedded read path never puts
// BaSyx' row bookkeeping (db_created_at, db_updated_at,
// administration_created_at, administration_updated_at) into the model. The
// replica's unchanged-row check relies on it: a commit that only touches
// those columns cannot change an event's content. The test reads every
// fixture, rewrites these columns in every table that has them, reads again
// in the same transaction, and requires identical results.
func TestReadAPIIgnoresBookkeepingColumns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	must(t, st.API.CreateSubmodel(allKindsSubmodel()))
	must(t, st.API.CreateSubmodel(specialSubmodel()))
	shell := shellParityShell()
	must(t, st.API.CreateShell(shell))
	shellID := shell["id"].(string)

	db := stdlib.OpenDB(*mustConnConfig(t, st.Primary.QueryURI))
	t.Cleanup(func() { _ = db.Close() })
	r, err := readapi.New()
	must(t, err)

	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()

	read := func() map[string]string {
		out := map[string]string{}
		put := func(key string, v any, err error) {
			must(t, err)
			b, err := json.Marshal(v)
			must(t, err)
			out[key] = string(b)
		}
		for _, id := range []string{allKindsSM, allKindsSpecial} {
			sm, err := r.ReadSubmodel(ctx, tx, id)
			must(t, err)
			j, err := jsonization.ToJsonable(sm)
			put("submodel "+id, j, err)
			for _, e := range sm.SubmodelElements() {
				path := deref(e.IDShort())
				el, err := r.ReadElement(ctx, tx, id, path)
				must(t, err)
				j, err := jsonization.ToJsonable(el)
				put("element "+id+"/"+path, j, err)
			}
		}
		sh, err := r.ReadShell(ctx, tx, shellID)
		must(t, err)
		j, err := jsonization.ToJsonable(sh)
		put("shell "+shellID, j, err)
		return out
	}

	before := read()

	rows, err := tx.QueryContext(ctx, `SELECT table_name, string_agg(column_name, ',')
		FROM information_schema.columns
		WHERE table_schema = 'public' AND column_name IN ('db_created_at', 'db_updated_at',
			'administration_created_at', 'administration_updated_at')
		GROUP BY table_name ORDER BY table_name`)
	must(t, err)
	type target struct{ table, cols string }
	var targets []target
	for rows.Next() {
		var tg target
		must(t, rows.Scan(&tg.table, &tg.cols))
		targets = append(targets, tg)
	}
	must(t, rows.Err())
	if len(targets) == 0 {
		t.Fatal("no table has db_created_at or db_updated_at: the schema moved, the test checks nothing")
	}
	hasAdmin := false
	for _, tg := range targets {
		hasAdmin = hasAdmin || strings.Contains(tg.cols, "administration_updated_at")
	}
	if !hasAdmin {
		t.Fatal("no table has administration_updated_at: the schema moved, the replica's bookkeeping list is stale")
	}

	touched := map[string]int64{}
	for _, tg := range targets {
		set := ""
		for _, c := range strings.Split(tg.cols, ",") {
			if set != "" {
				set += ", "
			}
			set += c + ` = '2000-01-01T00:00:00Z'`
		}
		res, err := tx.ExecContext(ctx, `UPDATE "`+tg.table+`" SET `+set)
		must(t, err)
		n, err := res.RowsAffected()
		must(t, err)
		touched[tg.table] = n
	}
	for _, table := range []string{"submodel", "submodel_element", "aas"} {
		if touched[table] == 0 {
			t.Fatalf("no %s row rewritten (%v): the fixture does not exercise the read path", table, touched)
		}
	}

	after := read()
	if !reflect.DeepEqual(before, after) {
		for k, v := range before {
			if after[k] != v {
				t.Errorf("%s changed with only bookkeeping columns rewritten:\n  before %s\n  after  %s", k, v, after[k])
			}
		}
	}
}
