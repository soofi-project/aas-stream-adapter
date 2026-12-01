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

// ErrReplicaLockLost is the cause a process stops with when its hold on the
// replica is gone (the lock's session was terminated or its connection
// dropped). Another process could take the replica from then on, so this one
// must not keep applying to it.
var ErrReplicaLockLost = errors.New("replica: the hold on the replica database was lost")

// lockCheckInterval is how often a held lock is confirmed. The check is also
// the lock connection's only traffic, which keeps idle-session timeouts and
// idle-connection cuts in between from ending the session unnoticed.
const lockCheckInterval = 10 * time.Second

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
// connection any other process opens to it. A session-level lock ends with
// its session, so a watcher confirms it periodically and closes Lost when it
// is gone. Behind a transaction-mode pooler (PgBouncer) session locks do not
// hold at all; the replica needs a direct or session-mode connection.
type Lock struct {
	conn *pgxpool.Conn
	lost chan struct{}
	stop chan struct{}
	done chan struct{}
}

// LockReplica takes the replica for this process, or fails with
// ErrReplicaInUse if another process holds it.
func LockReplica(ctx context.Context, pool *pgxpool.Pool) (*Lock, error) {
	return lockReplica(ctx, pool, lockCheckInterval)
}

func lockReplica(ctx context.Context, pool *pgxpool.Pool, every time.Duration) (*Lock, error) {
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
	l := &Lock{conn: c, lost: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
	go l.watch(every)
	return l, nil
}

// Lost is closed when the lock is found gone. A nil Lock never loses it.
func (l *Lock) Lost() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.lost
}

// watch confirms the lock every interval until Release, and closes lost on
// the first check that cannot confirm it.
func (l *Lock) watch(every time.Duration) {
	defer close(l.done)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
		}
		if !l.held() {
			close(l.lost)
			return
		}
	}
}

// held reports whether this session still holds ownerLock. An error counts
// as not held: a session that cannot answer cannot vouch for its lock.
func (l *Lock) held() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ok bool
	err := l.conn.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM pg_locks
			WHERE locktype = 'advisory' AND granted AND pid = pg_backend_pid()
			  AND objsubid = 1
			  AND ((classid::bigint << 32) | objid::bigint) = $1)`, ownerLock).Scan(&ok)
	return err == nil && ok
}

// Release gives the replica up and returns the connection to the pool.
// Idempotent; a nil Lock is a no-op.
func (l *Lock) Release() {
	if l == nil || l.conn == nil {
		return
	}
	close(l.stop)
	<-l.done
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = l.conn.Exec(ctx, `SELECT pg_advisory_unlock($1)`, ownerLock)
	l.conn.Release()
	l.conn = nil
}
