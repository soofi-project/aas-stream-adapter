package replica

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// The replica transaction is a database/sql transaction over the pgx driver.
//
// That is for step 2's sake: BaSyx Go's own read functions take a *sql.Tx, and
// they have to run inside the very transaction that applied the commit, or
// they would read a later state. The apply, the reconstruction written in this
// module and the outbox use pgx directly — native scanning of jsonb, arrays
// and numerics, and text parameters without type OIDs for the apply — on the
// same session, reached through sql.Conn.Raw.
//
// Rules that keep the two handles on one transaction:
//
//   - Raw callbacks never touch the *sql.Tx or *sql.Conn, and the *pgx.Conn
//     never escapes a callback. database/sql holds the driver connection's
//     lock for the callback; a Tx call from inside it would deadlock.
//   - Calls through SQL() (step 2) go between Raw callbacks, never inside one.
//   - Nothing closes the *sql.Conn while the transaction is open.

// DB wraps the replica pool for transactions.
type DB struct {
	pool *pgxpool.Pool
	db   *sql.DB
}

// NewDB returns a DB over pool (from OpenPool, so every connection runs under
// the replication role).
func NewDB(pool *pgxpool.Pool) *DB {
	return &DB{pool: pool, db: stdlib.OpenDBFromPool(pool)}
}

// Close releases the database/sql handle. The pool stays the caller's.
func (d *DB) Close() error { return d.db.Close() }

// SQLDB is the database/sql handle; tests read its Stats.
func (d *DB) SQLDB() *sql.DB { return d.db }

// Tx is one replica transaction.
type Tx struct {
	conn *sql.Conn
	tx   *sql.Tx
}

// SQL is the transaction as database/sql sees it, for read code that takes a
// *sql.Tx. Never use it inside a Raw callback.
func (t *Tx) SQL() *sql.Tx { return t.tx }

// Raw runs fn on the transaction's pgx connection. Everything fn executes is
// part of the transaction.
func (t *Tx) Raw(fn func(c *pgx.Conn) error) error {
	return t.conn.Raw(func(dc any) error {
		sc, ok := dc.(*stdlib.Conn)
		if !ok {
			return fmt.Errorf("replica: driver connection is %T, not *stdlib.Conn", dc)
		}
		return fn(sc.Conn())
	})
}

// InTx runs fn in a fresh replica transaction on a dedicated connection and
// commits if fn returns nil; any error rolls the transaction back.
func (d *DB) InTx(ctx context.Context, fn func(tx *Tx) error) (err error) {
	conn, err := d.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("replica: acquire connection: %w", err)
	}
	defer conn.Close()
	sqlTx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("replica: begin: %w", err)
	}
	// BaSyx Go defers its deferrable uniques (the submodel_element sibling
	// constraints, since schema v1.1.13) while it reconciles a PUT, so a
	// committed primary transaction may pass through colliding rows, and the
	// apply replays it row by row. The seed drops these constraints, and under
	// the replication role their deferred recheck (an internal trigger) most
	// likely does not fire at all; deferring them here keeps the replay from
	// stopping even where neither holds.
	if _, err := sqlTx.ExecContext(ctx, "SET CONSTRAINTS ALL DEFERRED"); err != nil {
		_ = sqlTx.Rollback()
		return fmt.Errorf("replica: defer constraints: %w", err)
	}
	if err := fn(&Tx{conn: conn, tx: sqlTx}); err != nil {
		_ = sqlTx.Rollback()
		return err
	}
	if err := sqlTx.Commit(); err != nil {
		return fmt.Errorf("replica: commit: %w", err)
	}
	return nil
}
