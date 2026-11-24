// Package pgq holds the query surface the PostgreSQL event derivation reads
// through.
//
// Reconstruction and identity resolution are written against Querier, not
// against a pool. The replica engine hands them the replica transaction's
// connection, so they read the state of exactly the commit being processed;
// the measurement-only live mode hands them the primary's pool, which
// reproduces the read-back on purpose. A *pgxpool.Pool, a *pgx.Conn and a
// pgx.Tx all satisfy it.
package pgq

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// Querier is the read surface of a pgx pool, connection or transaction.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}
