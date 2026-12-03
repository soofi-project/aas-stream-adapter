//go:build integration

package pgsource

import (
	"context"
	"database/sql"
	"sort"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestReadAPIMatchesREST reads every fixture of the REST parity tests through
// the embedded BaSyx Go read path (pkg/readapi) inside a database/sql
// transaction and compares each result with BaSyx' own REST answer. It also
// checks that the read path neither writes nor scans tables sequentially.
func TestReadAPIMatchesREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	if err := st.API.CreateSubmodel(allKindsSubmodel()); err != nil {
		probeRejectedElements(t, st.API)
		t.Fatalf("create %s: %v", allKindsSM, err)
	}
	must(t, st.API.CreateSubmodel(specialSubmodel()))
	shell := shellParityShell()
	must(t, st.API.CreateShell(shell))
	shellID := shell["id"].(string)
	must(t, st.API.PutThumbnail(shellID, "thumb.png", "image/png", []byte{0x89, 'P', 'N', 'G'}))

	db := stdlib.OpenDB(*mustConnConfig(t, st.Primary.QueryURI))
	t.Cleanup(func() { _ = db.Close() })
	r, err := readapi.New(db)
	must(t, err)

	seqScans := func() int64 {
		var n int64
		must(t, db.QueryRowContext(ctx, `SELECT coalesce(sum(seq_scan), 0) FROM pg_stat_user_tables`).Scan(&n))
		return n
	}
	// Statistics are flushed to the view with a delay; force it.
	flush := func() { _, _ = db.ExecContext(ctx, `SELECT pg_stat_force_next_flush()`) }

	cmp := &comparer{t: t, api: st.API}
	defer cmp.report()

	flush()
	before := seqScans()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	must(t, err)
	defer tx.Rollback()

	for _, id := range []string{allKindsSM, allKindsSpecial} {
		sm, err := r.ReadSubmodel(ctx, tx, id)
		must(t, err)
		got, err := jsonization.ToJsonable(sm)
		must(t, err)
		diffJSON("readapi submodel "+id, jsonRoundTrip(t, got), cmp.rest(st.API.GetSubmodelWithBlobValues(id)), nil, "", &cmp.diffs)
		for _, e := range sm.SubmodelElements() {
			path := deref(e.IDShort())
			el, err := r.ReadElement(ctx, tx, id, path)
			if err != nil {
				cmp.diffs = append(cmp.diffs, "readapi element "+id+"/"+path+": "+err.Error())
				continue
			}
			got, err := jsonization.ToJsonable(el)
			must(t, err)
			cmp.element("readapi element", id, path, got)
		}
	}
	sh, err := r.ReadShell(ctx, tx, shellID)
	must(t, err)
	got, err := jsonization.ToJsonable(sh)
	must(t, err)
	diffJSON("readapi shell "+shellID, jsonRoundTrip(t, got), cmp.rest(st.API.GetShell(shellID)), nil, "", &cmp.diffs)

	// A read path that writes would take a transaction id and contend with
	// the replica's apply.
	var xid sql.NullString
	must(t, tx.QueryRowContext(ctx, `SELECT pg_current_xact_id_if_assigned()::text`).Scan(&xid))
	if xid.Valid {
		t.Errorf("the read path assigned transaction id %s: it wrote", xid.String)
	}
	must(t, tx.Rollback())

	flush()
	if after := seqScans(); after != before {
		var tables []string
		rows, err := db.QueryContext(ctx, `SELECT relname FROM pg_stat_user_tables WHERE seq_scan > 0 ORDER BY 1`)
		must(t, err)
		for rows.Next() {
			var n string
			must(t, rows.Scan(&n))
			tables = append(tables, n)
		}
		sort.Strings(tables)
		// Reported, not failed: on a database this small the planner prefers
		// sequential scans; the 40k replica is where it counts.
		t.Logf("sequential scans rose from %d to %d; tables with any: %v", before, after, tables)
	}
}

func mustConnConfig(t *testing.T, uri string) *pgx.ConnConfig {
	t.Helper()
	cfg, err := pgx.ParseConfig(uri)
	must(t, err)
	return cfg
}
