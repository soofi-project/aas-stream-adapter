//go:build integration

package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// seedFixture writes a small but representative state through BaSyx Go: a
// submodel with a collection and a sibling, a value-only PATCH, a rename that
// re-creates children, a shell and a concept description.
func seedFixture(t *testing.T, api *itest.BasyxGoAPI, from, n int) {
	t.Helper()
	for i := from; i < from+n; i++ {
		sm := fmt.Sprintf("urn:itest:replica:sm:%d", i)
		must(t, api.CreateSubmodel(itest.GoSubmodelWithCollection(sm, "Coll", "a1", "b1")))
		must(t, api.PatchValue(sm, "Coll.a1", fmt.Sprintf("p%d", i)))
		must(t, api.PutElement(sm, "Coll", itest.GoCollection("Coll", "a2", "b2")))
		must(t, api.CreateShell(itest.GoShell(fmt.Sprintf("urn:itest:replica:aas:%d", i))))
		must(t, api.CreateConceptDescription(itest.GoConceptDescription(fmt.Sprintf("urn:itest:replica:cd:%d", i))))
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

// tableDigest is an order-independent fingerprint of a table's full content,
// comparable across two PostgreSQL instances.
func tableDigest(ctx context.Context, t *testing.T, q Querier, table string) (int64, string) {
	t.Helper()
	var n int64
	var d *string
	ident := quoteList([]string{table})
	if err := q.QueryRow(ctx,
		`SELECT count(*), md5(string_agg(x::text, '|' ORDER BY x::text)) FROM `+ident+` x`).Scan(&n, &d); err != nil {
		t.Fatalf("digest %s: %v", table, err)
	}
	if d == nil {
		return n, ""
	}
	return n, *d
}

// assertReplicaEqualsPrimary compares every published table row for row.
func assertReplicaEqualsPrimary(ctx context.Context, t *testing.T, primary, replica Querier, tables []string) {
	t.Helper()
	var rows int64
	for _, tbl := range tables {
		pn, pd := tableDigest(ctx, t, primary, tbl)
		rn, rd := tableDigest(ctx, t, replica, tbl)
		if pn != rn || pd != rd {
			t.Errorf("table %s differs: primary %d rows (%s), replica %d rows (%s)", tbl, pn, pd, rn, rd)
		}
		rows += pn
	}
	if rows == 0 {
		t.Fatal("no rows compared at all — the fixture wrote nothing")
	}
}

func secondaryIndexCount(ctx context.Context, t *testing.T, q Querier, tables []string) int {
	t.Helper()
	var n int
	if err := q.QueryRow(ctx, `
		SELECT count(*) FROM pg_index x
		JOIN pg_class t ON t.oid = x.indrelid
		JOIN pg_namespace ns ON ns.oid = t.relnamespace
		WHERE ns.nspname = 'public' AND t.relname = ANY($1)
		  AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = x.indexrelid)`, tables).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSeedAndRestartDecisions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	seedFixture(t, st.API, 0, 3)

	primary, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	replica, err := OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(replica.Close)

	published, err := PublishedTables(ctx, replica)
	must(t, err)
	indexesBefore := secondaryIndexCount(ctx, t, replica, published)

	cfg := PrepareConfig{
		PrimaryReplURI: st.Primary.ReplURI,
		Primary:        primary,
		Replica:        replica,
		SlotName:       "itest_replica",
		Publication:    "itest_replica_pub",
		SeedWorkers:    4,
		Logger:         testLogger(),
	}

	// A replica DSN naming the primary's own database is refused before
	// anything is written: a seed would truncate BaSyx.
	samePool, err := OpenPool(ctx, st.Primary.QueryURI)
	must(t, err)
	same := cfg
	same.Replica = samePool
	if _, err := Prepare(ctx, same); !errors.Is(err, ErrSameDatabase) {
		t.Fatalf("replica = primary: err = %v, want ErrSameDatabase", err)
	}
	samePool.Close()
	var leaked bool
	must(t, primary.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, outboxTable).Scan(&leaked))
	if leaked {
		t.Fatal("the refused Prepare provisioned the primary")
	}

	// First start: seeds.
	p, err := Prepare(ctx, cfg)
	must(t, err)
	if p.Seed == nil {
		t.Fatal("first start did not seed")
	}
	t.Logf("seed: %d tables, %d indexes, copy %s, index build %s, total %s, replica %d bytes, consistent point %s",
		p.Seed.Tables, p.Seed.Indexes, p.Seed.CopyDuration, p.Seed.IndexDuration, p.Seed.Total,
		p.Seed.ReplicaBytes, p.Seed.ConsistentPoint)
	assertReplicaEqualsPrimary(ctx, t, primary, replica, p.Tables)
	if got := secondaryIndexCount(ctx, t, replica, p.Tables); got != p.Seed.Indexes || got == 0 || got >= indexesBefore {
		t.Fatalf("secondary indexes after seed: %d (rebuilt %d), before: %d — want only the read-path set",
			got, p.Seed.Indexes, indexesBefore)
	}
	var saved int
	must(t, replica.QueryRow(ctx, `SELECT count(*) FROM `+seedIndexTable).Scan(&saved))
	if saved != 0 {
		t.Fatalf("%d saved index definitions left behind", saved)
	}
	var slotLSN string
	must(t, primary.QueryRow(ctx,
		`SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1`, cfg.SlotName).Scan(&slotLSN))
	if slotLSN != p.Seed.ConsistentPoint.String() {
		t.Fatalf("slot confirmed_flush_lsn %s, replica state %s", slotLSN, p.Seed.ConsistentPoint)
	}

	// Second start: resumes without touching the data.
	p2, err := Prepare(ctx, cfg)
	must(t, err)
	if p2.Seed != nil || p2.StartLSN != p.Seed.ConsistentPoint {
		t.Fatalf("restart: seed=%v start=%s, want resume at %s", p2.Seed != nil, p2.StartLSN, p.Seed.ConsistentPoint)
	}

	// Replica state lost while the slot lives: refuse without the flag.
	_, err = replica.Exec(ctx, `DELETE FROM `+stateTable)
	must(t, err)
	if _, err := Prepare(ctx, cfg); !errors.Is(err, ErrReseedRequired) {
		t.Fatalf("lost replica state: err = %v, want ErrReseedRequired", err)
	}

	// The same state left by a seed that died after creating its slot: the
	// marker lets the next start seed again without the flag.
	_, err = replica.Exec(ctx, `INSERT INTO `+seedPendTable+` (slot) VALUES ($1)`, cfg.SlotName)
	must(t, err)
	redo, err := Prepare(ctx, cfg)
	must(t, err)
	if redo.Seed == nil {
		t.Fatal("an unfinished seed was not redone")
	}
	var pendingLeft int
	must(t, replica.QueryRow(ctx, `SELECT count(*) FROM `+seedPendTable).Scan(&pendingLeft))
	if pendingLeft != 0 {
		t.Fatalf("%d seed markers left after a finished seed", pendingLeft)
	}
	_, err = replica.Exec(ctx, `DELETE FROM `+stateTable)
	must(t, err)

	// With the flag: re-seed, including what was written in between.
	seedFixture(t, st.API, 3, 1)
	reseed := cfg
	reseed.Reseed = true
	p3, err := Prepare(ctx, reseed)
	must(t, err)
	if p3.Seed == nil || p3.Seed.ConsistentPoint <= p.Seed.ConsistentPoint {
		t.Fatalf("re-seed: seed=%v, want a new seed past %s", p3.Seed, p.Seed.ConsistentPoint)
	}
	assertReplicaEqualsPrimary(ctx, t, primary, replica, p3.Tables)

	// A replica seeded from another cluster: refuse.
	var origin string
	must(t, replica.QueryRow(ctx, `SELECT system_id FROM `+stateTable).Scan(&origin))
	_, err = replica.Exec(ctx, `UPDATE `+stateTable+` SET system_id = 'another-cluster'`)
	must(t, err)
	if _, err := Prepare(ctx, cfg); !errors.Is(err, ErrReseedRequired) {
		t.Fatalf("foreign origin: err = %v, want ErrReseedRequired", err)
	}
	_, err = replica.Exec(ctx, `UPDATE `+stateTable+` SET system_id = $1`, origin)
	must(t, err)

	// A replica standing behind what its slot already confirmed: refuse.
	_, err = replica.Exec(ctx, `UPDATE `+stateTable+` SET lsn = '0/1'`)
	must(t, err)
	if _, err := Prepare(ctx, cfg); !errors.Is(err, ErrReseedRequired) {
		t.Fatalf("replica behind slot: err = %v, want ErrReseedRequired", err)
	}
	_, err = replica.Exec(ctx, `UPDATE `+stateTable+` SET lsn = $1::pg_lsn`, p3.Seed.ConsistentPoint.String())
	must(t, err)
	if _, err := Prepare(ctx, cfg); err != nil {
		t.Fatalf("restored state must resume: %v", err)
	}

	// Slot lost while the replica holds a position: refuse without the flag.
	_, err = primary.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, cfg.SlotName)
	must(t, err)
	if _, err := Prepare(ctx, cfg); !errors.Is(err, ErrReseedRequired) {
		t.Fatalf("lost slot: err = %v, want ErrReseedRequired", err)
	}
}

// TestReplicationRoleGrant pins the deployment requirement: a non-superuser
// role can run the apply with GRANT SET ON PARAMETER, and without it the pool
// refuses to open.
func TestReplicationRoleGrant(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	admin, err := pgxpool.New(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(admin.Close)

	for _, stmt := range []string{
		`CREATE ROLE granted LOGIN PASSWORD 'pw'`,
		`CREATE ROLE plain LOGIN PASSWORD 'pw'`,
		`GRANT SET ON PARAMETER session_replication_role TO granted`,
	} {
		_, err := admin.Exec(ctx, stmt)
		must(t, err)
	}

	withUser := func(user string) string {
		u, err := url.Parse(st.ReplicaURI)
		must(t, err)
		u.User = url.UserPassword(user, "pw")
		return u.String()
	}

	p, err := OpenPool(ctx, withUser("granted"))
	if err != nil {
		t.Fatalf("granted role: %v", err)
	}
	p.Close()

	if _, err := OpenPool(ctx, withUser("plain")); !errors.Is(err, ErrReplicationRole) {
		t.Fatalf("role without grant: err = %v, want ErrReplicationRole", err)
	}
}
