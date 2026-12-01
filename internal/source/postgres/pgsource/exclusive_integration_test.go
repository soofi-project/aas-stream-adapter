//go:build integration

package pgsource

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// TestOpenRefusesAReplicaInUse: a second process on the replica another
// process runs on is refused before it writes anything, even with
// SOURCE_REPLICA_RESEED=1. Without the lock that re-seed would empty the
// first process's replica and overwrite its position.
func TestOpenRefusesAReplicaInUse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	must(t, st.API.CreateShell(itest.GoShell("urn:itest:exclusive:aas")))

	open := func(slot string, reseed bool) (*Process, error) {
		return Open(ctx, Config{
			PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: slot,
			Reseed: reseed, Streams: gateStreams(gateLogger()), Logger: gateLogger(),
		})
	}

	first, err := open("itest_exclusive_a", false)
	must(t, err)
	t.Cleanup(first.Close)
	before := replicaPosition(ctx, t, first)

	if p, err := open("itest_exclusive_b", true); !errors.Is(err, replica.ErrReplicaInUse) {
		if p != nil {
			p.Close()
		}
		t.Fatalf("second process on the same replica: err = %v, want ErrReplicaInUse", err)
	}
	if after := replicaPosition(ctx, t, first); after != before {
		t.Fatalf("the refused process moved the replica from %s to %s", before, after)
	}

	// Once the first process is gone, the replica is free: the permitted
	// re-seed for the other slot now runs.
	first.Close()
	second, err := open("itest_exclusive_b", true)
	if err != nil {
		t.Fatalf("after the first process closed: %v", err)
	}
	second.Close()
}

// TestEngineStopsWhenTheReplicaLockIsLost: when the server ends the session
// that holds the replica lock, the engine stops with ErrReplicaLockLost
// instead of applying on, so a restart takes the lock again or is refused.
func TestEngineStopsWhenTheReplicaLockIsLost(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "itest_lock_lost",
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)
	src, err := p.Source("submodel")
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)

	admin, err := pgxpool.New(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(admin.Close)
	var n int
	must(t, admin.QueryRow(ctx, `
		SELECT count(pg_terminate_backend(l.pid)) FROM pg_locks l
		WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
		  AND ((l.classid::bigint << 32) | l.objid::bigint) = $1`,
		int64(0x6161737265706c32)).Scan(&n)) // replica.ownerLock
	if n != 1 {
		t.Fatalf("terminated %d lock sessions, want 1", n)
	}

	// The drain's channel closes once the engine stopped.
	deadline := time.After(60 * time.Second)
	for open := true; open; {
		select {
		case _, open = <-items:
		case <-deadline:
			t.Fatal("the engine kept running after the replica lock was lost")
		}
	}
	if err := p.Err(); !errors.Is(err, replica.ErrReplicaLockLost) {
		t.Fatalf("engine error = %v, want ErrReplicaLockLost", err)
	}
}

func replicaPosition(ctx context.Context, t *testing.T, p *Process) string {
	t.Helper()
	lsn, ok, err := replica.ReadState(ctx, p.replica)
	must(t, err)
	if !ok {
		t.Fatal("the replica holds no state")
	}
	return lsn.String()
}
