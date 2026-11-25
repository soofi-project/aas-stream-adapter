//go:build integration

package replica

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestTxSharesOneTransaction proves what the engine relies on: work through
// Raw (pgx) and through SQL() (database/sql) lands in one PostgreSQL
// transaction, a rollback undoes both, and the connection goes back to the
// pool afterwards.
func TestTxSharesOneTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pgc := itest.StartPostgres(ctx, t)
	pool, err := OpenPool(ctx, pgc.QueryURI)
	must(t, err)
	t.Cleanup(pool.Close)
	db := NewDB(pool)
	t.Cleanup(func() { _ = db.Close() })

	_, err = pool.Exec(ctx, `CREATE TABLE probe (k text PRIMARY KEY)`)
	must(t, err)

	count := func() int {
		var n int
		must(t, pool.QueryRow(ctx, `SELECT count(*) FROM probe`).Scan(&n))
		return n
	}

	// Same transaction: one xid from both handles; the replication role is
	// in force on the transaction's session.
	err = db.InTx(ctx, func(tx *Tx) error {
		var viaPgx, viaSQL, role string
		if err := tx.Raw(func(c *pgx.Conn) error {
			if _, err := c.Exec(ctx, `INSERT INTO probe VALUES ('pgx')`); err != nil {
				return err
			}
			if err := c.QueryRow(ctx, `SHOW session_replication_role`).Scan(&role); err != nil {
				return err
			}
			return c.QueryRow(ctx, `SELECT pg_current_xact_id()::text`).Scan(&viaPgx)
		}); err != nil {
			return err
		}
		if _, err := tx.SQL().ExecContext(ctx, `INSERT INTO probe VALUES ('sql')`); err != nil {
			return err
		}
		if err := tx.SQL().QueryRowContext(ctx, `SELECT pg_current_xact_id()::text`).Scan(&viaSQL); err != nil {
			return err
		}
		// A row written through one handle is visible through the other
		// before commit — only possible inside one transaction.
		var seen int
		if err := tx.Raw(func(c *pgx.Conn) error {
			return c.QueryRow(ctx, `SELECT count(*) FROM probe`).Scan(&seen)
		}); err != nil {
			return err
		}
		if viaPgx != viaSQL || seen != 2 || role != "replica" {
			t.Errorf("xid pgx=%s sql=%s, rows seen=%d, role=%s", viaPgx, viaSQL, seen, role)
		}
		return nil
	})
	must(t, err)
	if n := count(); n != 2 {
		t.Fatalf("after commit: %d rows, want 2", n)
	}

	// Rollback undoes both handles' work.
	boom := errors.New("boom")
	err = db.InTx(ctx, func(tx *Tx) error {
		if err := tx.Raw(func(c *pgx.Conn) error {
			_, err := c.Exec(ctx, `INSERT INTO probe VALUES ('pgx2')`)
			return err
		}); err != nil {
			return err
		}
		if _, err := tx.SQL().ExecContext(ctx, `INSERT INTO probe VALUES ('sql2')`); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if n := count(); n != 2 {
		t.Fatalf("after rollback: %d rows, want 2", n)
	}

	// Many Raw calls in one transaction, then the connection is released.
	err = db.InTx(ctx, func(tx *Tx) error {
		for range 50 {
			if err := tx.Raw(func(c *pgx.Conn) error {
				_, err := c.Exec(ctx, `SELECT 1`)
				return err
			}); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	itest.Eventually(t, 5*time.Second, func() error {
		if s := db.SQLDB().Stats(); s.InUse != 0 {
			return errors.New("database/sql still holds a connection in use")
		}
		if s := pool.Stat(); s.AcquiredConns() != 0 {
			return errors.New("the pgx pool still has an acquired connection")
		}
		return nil
	})
}

// TestTxDefersDeferrableUniques: BaSyx Go 1.1.5 (schema v1.1.13) makes the
// sibling uniques of submodel_element DEFERRABLE and defers them while it
// reconciles a PUT submodel, so a primary transaction may pass through rows
// that collide until it commits. The seed drops those constraints, but a
// replica that BaSyx' configuration service migrates in place gets them back.
// The apply replays the transaction row by row, so it must defer them too.
func TestTxDefersDeferrableUniques(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pgc := itest.StartPostgres(ctx, t)
	pool, err := OpenPool(ctx, pgc.QueryURI)
	must(t, err)
	t.Cleanup(pool.Close)
	db := NewDB(pool)
	t.Cleanup(func() { _ = db.Close() })

	_, err = pool.Exec(ctx, `
		CREATE TABLE sibling (
			id int PRIMARY KEY,
			position int NOT NULL,
			CONSTRAINT uq_sibling_pos UNIQUE (position) DEFERRABLE INITIALLY IMMEDIATE
		);
		INSERT INTO sibling VALUES (1, 0), (2, 1);`)
	must(t, err)

	// The swap as the primary committed it: the first update collides with
	// the second row until the second update moves it.
	err = db.InTx(ctx, func(tx *Tx) error {
		return tx.Raw(func(c *pgx.Conn) error {
			if _, err := c.Exec(ctx, `UPDATE sibling SET position = 1 WHERE id = 1`); err != nil {
				return err
			}
			_, err := c.Exec(ctx, `UPDATE sibling SET position = 0 WHERE id = 2`)
			return err
		})
	})
	if err != nil {
		t.Fatalf("swap of a deferrable unique: %v", err)
	}

	// A collision that survives to the commit is still refused.
	err = db.InTx(ctx, func(tx *Tx) error {
		return tx.Raw(func(c *pgx.Conn) error {
			_, err := c.Exec(ctx, `UPDATE sibling SET position = 0 WHERE id = 1`)
			return err
		})
	})
	if err == nil {
		t.Fatal("a collision at commit was accepted")
	}
}
