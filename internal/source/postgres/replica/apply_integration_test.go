//go:build integration

package replica

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// startApplyLoop streams from the replica's position and applies every commit
// in its own replica transaction, guarded by the replica's LSN. It is the bare
// apply path, without reconstruction or outbox, so a divergence it shows is
// the apply's alone.
func startApplyLoop(ctx context.Context, t *testing.T, st itest.BasyxGoStack, replica *pgxpool.Pool, slot, pub string, from pglogrepl.LSN, unchanged *atomic.Int64) {
	t.Helper()
	streamer, err := cdc.NewWalStreamer(ctx, cdc.WalStreamerConfig{
		ReplURI: st.Primary.ReplURI, QueryURI: st.Primary.QueryURI,
		SlotName: slot, Publication: pub, Logger: testLogger(),
	})
	must(t, err)
	applier := NewApplier()
	handler := func(tg cdc.TxGroup) error {
		conn, err := replica.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(context.Background())
		lsn, ok, err := ReadState(ctx, tx)
		if err != nil {
			return err
		}
		if ok && tg.CommitLSN <= lsn {
			return nil
		}
		for _, c := range tg.Changes {
			for _, st := range c.States {
				if st == cdc.ColumnUnchanged {
					unchanged.Add(1)
				}
			}
		}
		if err := applier.Apply(ctx, conn.Conn().PgConn(), tg.Changes); err != nil {
			return err
		}
		if err := writeState(ctx, tx, tg.CommitLSN); err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		streamer.ConfirmLSN(tg.CommitLSN)
		return nil
	}
	sctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		err := streamer.Stream(sctx, from, handler)
		if err != nil && sctx.Err() == nil {
			t.Errorf("apply loop stopped: %v", err)
		}
		done <- err
	}()
	t.Cleanup(func() {
		cancel()
		streamer.Close()
		<-done
	})
}

func TestApplyKeepsReplicaEqualToPrimary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	seedFixture(t, st.API, 0, 2)

	primary, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	replica, err := OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(replica.Close)

	// As deployed: the adapter sets REPLICA IDENTITY FULL on these, so their
	// UPDATEs carry old tuples and their DELETEs whole rows.
	for _, tbl := range []string{"submodel", "submodel_element", "multilanguage_property_value"} {
		_, err := primary.Exec(ctx, "ALTER TABLE "+tbl+" REPLICA IDENTITY FULL")
		must(t, err)
	}

	const slot, pub = "itest_apply", "itest_apply_pub"
	p, err := Prepare(ctx, PrepareConfig{
		PrimaryReplURI: st.Primary.ReplURI, Primary: primary, Replica: replica,
		SlotName: slot, Publication: pub, SeedWorkers: 2, Logger: testLogger(),
	})
	must(t, err)
	var unchanged atomic.Int64
	startApplyLoop(ctx, t, st, replica, slot, pub, p.StartLSN, &unchanged)

	api := st.API
	sm := "urn:itest:apply:sm"
	big := make([]byte, 15000)
	_, _ = rand.Read(big)
	bigValue := hex.EncodeToString(big) // 30 kB, incompressible enough to be stored out of line

	ops := []struct {
		name string
		do   func() error
	}{
		{"create submodel", func() error { return api.CreateSubmodel(itest.GoSubmodelWithCollection(sm, "Coll", "a1", "b1")) }},
		{"patch value", func() error { return api.PatchValue(sm, "Coll.a1", "patched") }},
		{"put rename re-creates children", func() error { return api.PutElement(sm, "Coll", itest.GoCollection("Coll", "a2", "b2")) }},
		{"patch renamed child", func() error { return api.PatchValue(sm, "Coll.a2", "after-rename") }},
		{"create nested element", func() error { return api.CreateElement(sm, "Coll", itest.GoProperty("c1", "1")) }},
		{"delete nested element", func() error { return api.DeleteElement(sm, "Coll.c1") }},
		{"create large value", func() error { return api.CreateElement(sm, "", itest.GoProperty("big", bigValue)) }},
		{"update a row without its TOASTed column", func() error {
			_, err := primary.Exec(ctx, `UPDATE property_element SET db_updated_at = now() WHERE length(value_text) > 20000`)
			return err
		}},
		{"patch sibling of large value", func() error { return api.PatchValue(sm, "top", "t1") }},
		{"create shell", func() error { return api.CreateShell(itest.GoShell("urn:itest:apply:aas")) }},
		{"put shell", func() error {
			s := itest.GoShell("urn:itest:apply:aas")
			s["idShort"] = "renamed"
			return api.PutShell("urn:itest:apply:aas", s)
		}},
		{"create cd", func() error { return api.CreateConceptDescription(itest.GoConceptDescription("urn:itest:apply:cd")) }},
		{"put cd", func() error {
			cd := itest.GoConceptDescription("urn:itest:apply:cd")
			cd["idShort"] = "renamed"
			return api.PutConceptDescription("urn:itest:apply:cd", cd)
		}},
		{"delete cd", func() error { return api.DeleteConceptDescription("urn:itest:apply:cd") }},
		{"delete shell", func() error { return api.DeleteShell("urn:itest:apply:aas") }},
		{"delete a seeded submodel (cascade)", func() error { return api.DeleteSubmodel("urn:itest:replica:sm:0") }},
	}
	for _, op := range ops {
		if err := op.do(); err != nil {
			t.Fatalf("%s: %v", op.name, err)
		}
	}

	// The unchanged-TOAST path must actually have been exercised, otherwise
	// the equality below proves nothing about it.
	var toasted int
	must(t, primary.QueryRow(ctx, `SELECT count(*) FROM property_element WHERE length(value_text) > 20000`).Scan(&toasted))
	if toasted != 1 {
		t.Fatalf("large values on the primary: %d, want 1", toasted)
	}

	itest.Eventually(t, 30*time.Second, func() error {
		if unchanged.Load() == 0 {
			return fmt.Errorf("no unchanged-TOAST column reached the apply yet")
		}
		return nil
	})

	diff := func() []string {
		var out []string
		for _, tbl := range p.Tables {
			pn, pd := tableDigest(ctx, t, primary, tbl)
			rn, rd := tableDigest(ctx, t, replica, tbl)
			if pn != rn || pd != rd {
				out = append(out, fmt.Sprintf("%s (primary %d rows, replica %d)", tbl, pn, rn))
			}
		}
		return out
	}
	deadline := time.Now().Add(60 * time.Second)
	for d := diff(); len(d) > 0; d = diff() {
		if time.Now().After(deadline) {
			for _, q := range []string{`SELECT id::text FROM property_element ORDER BY 1`} {
				t.Logf("primary %s: %v", q, ids(ctx, t, primary, q))
				t.Logf("replica %s: %v", q, ids(ctx, t, replica, q))
			}
			t.Fatalf("replica differs from primary: %v", d)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func ids(ctx context.Context, t *testing.T, q Querier, sql string) []string {
	t.Helper()
	rows, err := q.Query(ctx, sql)
	must(t, err)
	var out []string
	for rows.Next() {
		var v string
		must(t, rows.Scan(&v))
		out = append(out, v)
	}
	return out
}
