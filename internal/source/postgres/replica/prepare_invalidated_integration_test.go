//go:build integration

package replica

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestPrepareRefusesInvalidatedSlot covers the case max_slot_wal_keep_size
// exists to produce: the server dropped WAL an idle slot still needed and
// invalidated it. The slot row survives, so an existence check alone would
// resume from it, and the engine would fail later at START_REPLICATION with a
// message about replication internals, in a restart loop. Prepare has to
// refuse at the start instead, naming the invalidation and the way out — and
// that way out (SOURCE_REPLICA_RESEED=1) has to work on an invalidated slot.
//
// It runs on its own stack: a retention of zero invalidates every idle slot
// on the primary, which would break the other tests' slots.
func TestPrepareRefusesInvalidatedSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// Retention of zero, so the first checkpoint after the slot goes idle
	// invalidates it.
	st := itest.StartBasyxGoStackWith(ctx, t, map[string]string{"max_slot_wal_keep_size": "0"})

	primary, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	replica, err := OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(replica.Close)

	cfg := PrepareConfig{
		PrimaryReplURI: st.Primary.ReplURI,
		Primary:        primary,
		Replica:        replica,
		SlotName:       "itest_invalidated",
		Publication:    "itest_invalidated_pub",
		SeedWorkers:    2,
		Logger:         testLogger(),
	}

	p, err := Prepare(ctx, cfg)
	must(t, err)
	if p.Seed == nil {
		t.Fatal("first start did not seed")
	}

	invalidateSlot(ctx, t, primary, cfg.SlotName)

	// Without permission: refuse, and say why.
	_, err = Prepare(ctx, cfg)
	if !errors.Is(err, ErrReseedRequired) {
		t.Fatalf("invalidated slot: err = %v, want ErrReseedRequired", err)
	}
	if !strings.Contains(err.Error(), "wal_status="+walStatusLost) {
		t.Errorf("the refusal must name wal_status=%s so an operator can act on it, got: %v", walStatusLost, err)
	}

	// With permission: the invalidated slot is dropped and the replica
	// re-seeded from a new one.
	reseed := cfg
	reseed.Reseed = true
	p2, err := Prepare(ctx, reseed)
	must(t, err)
	if p2.Seed == nil {
		t.Fatal("re-seed over an invalidated slot did not seed")
	}
	if status := slotWALStatus(ctx, t, primary, cfg.SlotName); status == walStatusLost {
		t.Fatalf("the re-seed kept the invalidated slot (wal_status=%s)", status)
	}

	// And the next start resumes from the new slot.
	p3, err := Prepare(ctx, cfg)
	must(t, err)
	if p3.Seed != nil || p3.StartLSN != p2.Seed.ConsistentPoint {
		t.Fatalf("restart after re-seed: seed=%v start=%s, want resume at %s",
			p3.Seed != nil, p3.StartLSN, p2.Seed.ConsistentPoint)
	}
}

// invalidateSlot produces WAL and checkpoints until the server invalidates
// the idle slot. Invalidation happens at checkpoint time, not at write time.
func invalidateSlot(ctx context.Context, t *testing.T, primary *pgxpool.Pool, slot string) {
	t.Helper()
	// Outside public: Prepare compares the primary's public tables with the
	// replica's, and a filler table there would fail that check first.
	_, err := primary.Exec(ctx, `CREATE SCHEMA itest_filler; CREATE TABLE itest_filler.wal (id int)`)
	must(t, err)
	var status string
	for i := 0; i < 30; i++ {
		_, err := primary.Exec(ctx, `INSERT INTO itest_filler.wal VALUES ($1)`, i)
		must(t, err)
		_, err = primary.Exec(ctx, `SELECT pg_switch_wal()`)
		must(t, err)
		_, err = primary.Exec(ctx, `CHECKPOINT`)
		must(t, err)
		if status = slotWALStatus(ctx, t, primary, slot); status == walStatusLost {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Not a Skip: with max_slot_wal_keep_size=0 and a checkpoint per cycle,
	// invalidation is deterministic and arrives within the first few cycles.
	// Skipping would let a broken setup turn a real regression into a green
	// run, silently and forever.
	t.Fatalf("slot %s was not invalidated after 30 switch/checkpoint cycles (wal_status=%q); "+
		"the setup no longer produces the state under test", slot, status)
}

func slotWALStatus(ctx context.Context, t *testing.T, q Querier, slot string) string {
	t.Helper()
	var status string
	must(t, q.QueryRow(ctx,
		`SELECT coalesce(wal_status, '') FROM pg_replication_slots WHERE slot_name = $1`, slot).Scan(&status))
	return status
}
