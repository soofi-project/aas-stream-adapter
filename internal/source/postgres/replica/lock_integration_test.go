//go:build integration

package replica

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestLockReplicaIsExclusive: a second holder of the same replica database is
// refused while the first holds it, and succeeds once the first released it.
// The probe lock of verifyDistinct must not collide with the held lock, or a
// running process would make every later start look like "replica = primary".
func TestLockReplicaIsExclusive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	conns := itest.StartPostgres(ctx, t)

	// Two pools on one database stand for two processes.
	first, err := pgxpool.New(ctx, conns.QueryURI)
	must(t, err)
	t.Cleanup(first.Close)
	second, err := pgxpool.New(ctx, conns.QueryURI)
	must(t, err)
	t.Cleanup(second.Close)

	held, err := LockReplica(ctx, first)
	must(t, err)

	if _, err := LockReplica(ctx, second); !errors.Is(err, ErrReplicaInUse) {
		t.Fatalf("second holder: err = %v, want ErrReplicaInUse", err)
	}

	// verifyDistinct against another database still passes while the lock is
	// held: its probe uses a key of its own.
	admin, err := pgxpool.New(ctx, conns.QueryURI)
	must(t, err)
	t.Cleanup(admin.Close)
	_, err = admin.Exec(ctx, `CREATE DATABASE other_primary`)
	must(t, err)
	otherCfg, err := pgxpool.ParseConfig(conns.QueryURI)
	must(t, err)
	otherCfg.ConnConfig.Database = "other_primary"
	other, err := pgxpool.NewWithConfig(ctx, otherCfg)
	must(t, err)
	t.Cleanup(other.Close)
	if err := verifyDistinct(ctx, other, second); err != nil {
		t.Fatalf("verifyDistinct while the replica lock is held: %v", err)
	}

	held.Release()
	held.Release() // idempotent
	again, err := LockReplica(ctx, second)
	if err != nil {
		t.Fatalf("after release: %v", err)
	}
	again.Release()
}

// TestLockReplicaNoticesALostLock: a session-level lock ends with its
// session. When the server terminates the lock's session, Lost closes, so
// the process stops before another one can take the replica under it. While
// the lock holds, Lost stays open.
func TestLockReplicaNoticesALostLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	must(t, err)
	t.Cleanup(pool.Close)
	admin, err := pgxpool.New(ctx, conns.QueryURI)
	must(t, err)
	t.Cleanup(admin.Close)

	l, err := lockReplica(ctx, pool, 100*time.Millisecond)
	must(t, err)
	defer l.Release()

	select {
	case <-l.Lost():
		t.Fatal("Lost closed while the lock was held")
	case <-time.After(500 * time.Millisecond):
	}

	terminateLockHolder(ctx, t, admin)
	select {
	case <-l.Lost():
	case <-time.After(10 * time.Second):
		t.Fatal("the terminated lock session went unnoticed")
	}
}

// terminateLockHolder ends the session that holds ownerLock, as an operator's
// pg_terminate_backend or a dropped connection would.
func terminateLockHolder(ctx context.Context, t *testing.T, admin *pgxpool.Pool) {
	t.Helper()
	var n int
	must(t, admin.QueryRow(ctx, `
		SELECT count(pg_terminate_backend(pid)) FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 1
		  AND ((classid::bigint << 32) | objid::bigint) = $1`, ownerLock).Scan(&n))
	if n != 1 {
		t.Fatalf("terminated %d lock sessions, want 1", n)
	}
}
