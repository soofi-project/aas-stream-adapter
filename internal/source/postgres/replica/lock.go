package replica

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ownerLock is the advisory lock key a process holds on its replica for as
// long as it runs. It differs from sameDatabaseLock, which verifyDistinct
// takes and drops again, so the two never collide.
const ownerLock int64 = 0x6161737265706c32

// ErrReplicaInUse is returned when another process holds the replica.
var ErrReplicaInUse = errors.New("replica: the replica database is in use by another process")

// Lock is a process's exclusive hold on its replica database.
//
// A replica belongs to exactly one process: its single state row is one WAL
// position of one slot, and a seed empties every table. A second adapter or
// bridge pointed at the same SOURCE_REPLICA_URI would find a replica whose
// slot is not its own, and a re-seed permitted for it would empty the replica
// under the process applying to it, which then keeps deriving events from a
// wrong state without any error. Holding an advisory lock for the life of the
// process turns that into a refusal at the start, before anything is written,
// whatever SOURCE_REPLICA_RESEED says.
//
// The lock lives on one connection taken from the pool and kept until
// Release; advisory locks are scoped to the database, so it covers every
// connection any other process opens to it.
type Lock struct {
	conn *pgxpool.Conn
}

// LockReplica takes the replica for this process, or fails with
// ErrReplicaInUse if another process holds it.
func LockReplica(ctx context.Context, pool *pgxpool.Pool) (*Lock, error) {
	c, err := pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("replica: acquire the lock connection: %w", err)
	}
	var ok bool
	if err := c.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, ownerLock).Scan(&ok); err != nil {
		c.Release()
		return nil, fmt.Errorf("replica: take the replica lock: %w", err)
	}
	if !ok {
		c.Release()
		return nil, fmt.Errorf("%w: each adapter or bridge process needs a replica database of its own "+
			"(SOURCE_REPLICA_URI); SOURCE_REPLICA_RESEED does not override this, since a re-seed would "+
			"empty the replica the other process is applying to", ErrReplicaInUse)
	}
	return &Lock{conn: c}, nil
}

// Release gives the replica up and returns the connection to the pool.
// Idempotent; a nil Lock is a no-op.
func (l *Lock) Release() {
	if l == nil || l.conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = l.conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, ownerLock)
	l.conn.Release()
	l.conn = nil
}
