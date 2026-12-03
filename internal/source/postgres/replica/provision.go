package replica

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// The replica's own tables. They live in the replica database only and are
// excluded from the publication by their prefix.
const (
	outboxTable    = "adapter_outbox"
	stateTable     = "adapter_replica_state"
	seedIndexTable = "adapter_seed_index"
	seedPendTable  = "adapter_seed_pending"
)

// provisionDDL creates the replica's bookkeeping. Idempotent.
//
//   - adapter_outbox holds the events not yet delivered, per stream, in
//     (lsn, seq) order. A commit producing no event writes no row.
//   - adapter_replica_state holds the commit LSN the replica stands at. It is
//     written in the same transaction as the rows and the outbox, so the three
//     can never disagree. system_id is the primary cluster's system
//     identifier at seed time: an LSN means nothing on another cluster.
//     seed_lsn is the consistent point of the seed the replica stems from:
//     the generation drain checkpoints carry, so a checkpoint stored before
//     a re-seed is never taken for a position in the new outbox.
//   - adapter_seed_index keeps the secondary index definitions the seed
//     dropped for the bulk copy, so a seed that dies before rebuilding them
//     can still restore them on the next attempt.
//   - adapter_seed_pending names the slot of a seed that has started and not
//     finished. Such a slot has produced no event yet, so the next start may
//     drop it and seed again without SOURCE_REPLICA_RESEED.
const provisionDDL = `
CREATE TABLE IF NOT EXISTS ` + outboxTable + ` (
	stream     text   NOT NULL,
	lsn        pg_lsn NOT NULL,
	seq        int    NOT NULL,
	commit_id  text   NOT NULL,
	payload    bytea  NOT NULL,
	PRIMARY KEY (stream, lsn, seq)
);
ALTER TABLE ` + outboxTable + ` ADD COLUMN IF NOT EXISTS changes_registrations boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS ` + stateTable + ` (
	id         int    PRIMARY KEY CHECK (id = 1),
	lsn        pg_lsn NOT NULL,
	system_id  text   NOT NULL
);
ALTER TABLE ` + stateTable + ` ADD COLUMN IF NOT EXISTS seed_lsn pg_lsn;
CREATE TABLE IF NOT EXISTS ` + seedIndexTable + ` (
	index_name  text PRIMARY KEY,
	table_name  text NOT NULL,
	definition  text NOT NULL
);
CREATE TABLE IF NOT EXISTS ` + seedPendTable + ` (
	slot  text PRIMARY KEY
);`

// replicationRole is the session setting under which the apply runs. With it,
// user triggers and foreign-key enforcement (including ON DELETE CASCADE) do
// not fire — exactly what PostgreSQL's own logical replication does on a
// subscriber.
//
// It is needed because everything BaSyx' triggers and cascades produce on the
// primary is already in the WAL as a row change of its own: a
// *_set_db_updated_at trigger firing again would stamp a different
// db_updated_at, a *_sync_administration_timestamps trigger would update the
// parent twice, and a cascade would delete rows the WAL is about to delete
// itself.
//
// Setting it needs superuser or, from PostgreSQL 15 on,
// GRANT SET ON PARAMETER session_replication_role TO <role>.
const replicationRole = "replica"

// ErrReplicationRole is returned when the replica connection cannot run under
// session_replication_role = replica.
var ErrReplicationRole = errors.New("replica: cannot set session_replication_role = replica")

// OpenPool opens the replica pool. Every connection is switched to the
// replication role as it is established, and the setting is read back:
// an apply that silently ran with triggers on would drift from the primary
// without any error, so this fails fast instead.
func OpenPool(ctx context.Context, uri string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(uri)
	if err != nil {
		return nil, fmt.Errorf("replica: parse replica URI: %w", err)
	}
	// Temporal values are read as to_json text, which follows two session
	// settings: the time zone sets the offset of a TIMESTAMPTZ, and IntervalStyle
	// the form of an INTERVAL (postgres "00:00:01", iso_8601 "PT1S"). Pin both
	// so events do not depend on how the replica instance is configured.
	// IntervalStyle is pinned to PostgreSQL's default (see fillBasicEventElement),
	// which is also the style the replication connection receives values in
	// (cdc.valueTextParams), parsed by the apply on these connections. DateStyle and
	// extra_float_digits need no pin: to_json renders dates as ISO 8601 under
	// any DateStyle, and numeric values are NUMERIC, cast to text in SQL.
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
	cfg.ConnConfig.RuntimeParams["intervalstyle"] = "postgres"
	// The unchanged-content check compares values as text in this session
	// (unchanged.go). With extra_float_digits <= 0 two different float values
	// could render alike and a real change would be dropped; 3 renders every
	// float exactly, whatever the server or role default is.
	cfg.ConnConfig.RuntimeParams["extra_float_digits"] = "3"
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		return setReplicationRole(ctx, c)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("replica: open replica pool: %w", err)
	}
	// NewWithConfig connects lazily; acquire once so a missing grant fails
	// here, at startup, rather than at the first commit.
	c, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("replica: connect to replica: %w", err)
	}
	c.Release()
	return pool, nil
}

func setReplicationRole(ctx context.Context, c *pgx.Conn) error {
	if _, err := c.Exec(ctx, "SET session_replication_role = "+replicationRole); err != nil {
		return fmt.Errorf("%w: %v. The role needs superuser or "+
			"GRANT SET ON PARAMETER session_replication_role TO <role> (PostgreSQL 15+)",
			ErrReplicationRole, err)
	}
	var got string
	if err := c.QueryRow(ctx, "SHOW session_replication_role").Scan(&got); err != nil {
		return fmt.Errorf("%w: read back: %v", ErrReplicationRole, err)
	}
	if got != replicationRole {
		return fmt.Errorf("%w: setting reads back as %q", ErrReplicationRole, got)
	}
	return nil
}

// Provision creates the replica's bookkeeping tables if they are missing.
func Provision(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, provisionDDL); err != nil {
		return fmt.Errorf("replica: provision bookkeeping tables: %w", err)
	}
	return nil
}

// ErrSchemaMismatch is returned when primary and replica carry different
// BaSyx Go schema versions.
var ErrSchemaMismatch = errors.New("replica: primary and replica schema versions differ")

// VerifySchemaMatch refuses to run unless the replica was migrated to the
// primary's BaSyx Go schema version and both are in a clean state. The apply
// writes the primary's rows into the replica's tables column by column; a
// replica one migration behind would accept most of them and silently drop or
// misplace the rest.
func VerifySchemaMatch(ctx context.Context, primary, replica cdc.RowQuerier) error {
	pv, ps, err := cdc.ReadSchemaVersion(ctx, primary)
	if err != nil {
		return fmt.Errorf("replica: read primary schema version: %w", err)
	}
	rv, rs, err := cdc.ReadSchemaVersion(ctx, replica)
	if err != nil {
		return fmt.Errorf("replica: read replica schema version: %w", err)
	}
	if rv == "" {
		return fmt.Errorf("%w: the replica has no basyxsystem marker. Run BaSyx' "+
			"configuration service (basyxconfigurationservice-go) at the primary's "+
			"version against the replica database first", ErrSchemaMismatch)
	}
	if pv != rv || ps != rs {
		return fmt.Errorf("%w: primary %s (%s), replica %s (%s). Migrate the replica with "+
			"the configuration service of the primary's BaSyx Go version",
			ErrSchemaMismatch, pv, ps, rv, rs)
	}
	return nil
}

// ReadState returns the commit LSN the replica stands at, and whether the
// replica has been seeded at all.
func ReadState(ctx context.Context, q cdc.RowQuerier) (pglogrepl.LSN, bool, error) {
	var s string
	err := q.QueryRow(ctx, `SELECT lsn::text FROM `+stateTable+` WHERE id = 1`).Scan(&s)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("replica: read replica state: %w", err)
	}
	lsn, err := pglogrepl.ParseLSN(s)
	if err != nil {
		return 0, false, fmt.Errorf("replica: parse replica state %q: %w", s, err)
	}
	return lsn, true, nil
}

// Execer is the write surface of a pgx connection or transaction.
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// ReadOrigin returns the primary system identifier the replica was seeded
// from, or "" if it holds no state.
func ReadOrigin(ctx context.Context, q cdc.RowQuerier) (string, error) {
	var id string
	err := q.QueryRow(ctx, `SELECT system_id FROM `+stateTable+` WHERE id = 1`).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("replica: read replica origin: %w", err)
	}
	return id, nil
}

// writeState advances the replica's position to lsn. It runs in the
// transaction that applies the commit at lsn.
func writeState(ctx context.Context, e Execer, lsn pglogrepl.LSN) error {
	tag, err := e.Exec(ctx, `UPDATE `+stateTable+` SET lsn = $1::pg_lsn WHERE id = 1`, lsn.String())
	if err != nil {
		return fmt.Errorf("replica: write replica state: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("replica: write replica state: the replica holds no state row — it was never seeded")
	}
	return nil
}

// writeSeedState records the position and origin of a fresh seed.
func writeSeedState(ctx context.Context, e Execer, lsn pglogrepl.LSN, systemID string) error {
	_, err := e.Exec(ctx, `
		INSERT INTO `+stateTable+` (id, lsn, system_id, seed_lsn) VALUES (1, $1::pg_lsn, $2, $1::pg_lsn)
		ON CONFLICT (id) DO UPDATE SET lsn = EXCLUDED.lsn, system_id = EXCLUDED.system_id, seed_lsn = EXCLUDED.seed_lsn`,
		lsn.String(), systemID)
	if err != nil {
		return fmt.Errorf("replica: write seed state: %w", err)
	}
	return nil
}

// readSeedGeneration returns the consistent point of the seed the replica
// stems from, 0 for a replica seeded before the generation was recorded.
func readSeedGeneration(ctx context.Context, q cdc.RowQuerier) (pglogrepl.LSN, error) {
	var s *string
	if err := q.QueryRow(ctx, `SELECT seed_lsn::text FROM `+stateTable+` WHERE id = 1`).Scan(&s); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("replica: read seed generation: %w", err)
	}
	if s == nil {
		return 0, nil
	}
	lsn, err := pglogrepl.ParseLSN(*s)
	if err != nil {
		return 0, fmt.Errorf("replica: parse seed generation %q: %w", *s, err)
	}
	return lsn, nil
}
