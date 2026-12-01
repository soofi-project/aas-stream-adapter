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
