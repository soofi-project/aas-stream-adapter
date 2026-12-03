//go:build integration

package submodel

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestReadAPILatency times the adapter's own reconstruction against BaSyx
// Go's read path (pkg/readapi) on the same submodel and root element, each
// inside a transaction as the replica engine runs them. It reports the
// medians; it fails only if the read path is slower by more than the factor
// in readAPISlowdownLimit, the coarse go/no-go before the engine is switched.
//
// The test reads the primary from the host, so every round trip crosses the
// container network: the adapter's reconstruction issues one query per
// element and pays that many round trips, BaSyx' read path a handful. Inside
// the Docker network the gap is far smaller. The gate that counts is
// commit-to-broker p50 end to end, measured by the harness.
func TestReadAPILatency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	// The shape of the synthetic write-path dataset: properties under a
	// collection, 60 per submodel.
	const sm = "urn:itest:readapi:latency"
	children := make([]string, 60)
	for i := range children {
		children[i] = fmt.Sprintf("p%02d", i)
	}
	mustLat(t, st.API.CreateSubmodel(itest.GoSubmodelWithCollection(sm, "Coll", children...)))

	conn, err := pgx.Connect(ctx, st.Primary.QueryURI)
	mustLat(t, err)
	t.Cleanup(func() { conn.Close(context.Background()) })
	cfg, err := pgx.ParseConfig(st.Primary.QueryURI)
	mustLat(t, err)
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	r, err := readapi.New(db)
	mustLat(t, err)

	var rootID string
	mustLat(t, conn.QueryRow(ctx, `SELECT e.id::text FROM submodel_element e JOIN submodel s ON s.id = e.submodel_id
		WHERE s.submodel_identifier = $1 AND e.parent_sme_id IS NULL`, sm).Scan(&rootID))

	own := dbReader{q: conn, schema: &schemaStorage{}}
	const n = 200
	median := func(name string, f func() error) time.Duration {
		t.Helper()
		ds := make([]time.Duration, 0, n)
		for i := 0; i < n+20; i++ {
			start := time.Now()
			mustLat(t, f())
			if i >= 20 { // warm-up
				ds = append(ds, time.Since(start))
			}
		}
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		t.Logf("%-28s p50 %v  p95 %v", name, ds[n/2], ds[n*95/100])
		return ds[n/2]
	}
	inPgxTx := func(fn func() error) func() error {
		return func() error {
			tx, err := conn.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)
			return fn()
		}
	}
	inSQLTx := func(fn func(tx *sql.Tx) error) func() error {
		return func() error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			return fn(tx)
		}
	}

	ownSM := median("own submodel", inPgxTx(func() error { _, err := own.readSubmodel(ctx, sm); return err }))
	apiSM := median("readapi submodel", inSQLTx(func(tx *sql.Tx) error { _, err := r.ReadSubmodel(ctx, tx, sm); return err }))
	ownEl := median("own root element", inPgxTx(func() error { _, err := own.readElement(ctx, rootID); return err }))
	apiEl := median("readapi root element", inSQLTx(func(tx *sql.Tx) error { _, err := r.ReadElement(ctx, tx, sm, "Coll"); return err }))

	for _, c := range []struct {
		name      string
		own, read time.Duration
	}{{"submodel", ownSM, apiSM}, {"root element", ownEl, apiEl}} {
		f := float64(c.read) / float64(c.own)
		t.Logf("%s: readapi / own = %.2f", c.name, f)
		if f > readAPISlowdownLimit {
			t.Errorf("%s: BaSyx' read path is %.1fx the adapter's reconstruction (limit %.1fx)", c.name, f, readAPISlowdownLimit)
		}
	}
}

// readAPISlowdownLimit is generous on purpose: reconstruction is one span of
// several in commit-to-broker latency, whose gate (+20 % at p50) is measured
// end to end, not here.
const readAPISlowdownLimit = 5.0

func mustLat(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
