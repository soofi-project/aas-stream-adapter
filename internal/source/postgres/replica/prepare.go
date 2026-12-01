package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PrepareConfig describes the replica a process runs on.
type PrepareConfig struct {
	PrimaryReplURI string
	Primary        *pgxpool.Pool
	Replica        *pgxpool.Pool
	SlotName       string
	Publication    string
	// Reseed permits re-seeding a replica that cannot resume
	// (SOURCE_REPLICA_RESEED=1). Re-seeding skips every commit between the
	// replica's last position and the new slot: those changes reach the
	// replica as state but produce no events.
	Reseed      bool
	SeedWorkers int
	Logger      *slog.Logger
}

// Prepared is the outcome of Prepare.
type Prepared struct {
	// StartLSN is where streaming resumes: the replica's position.
	StartLSN pglogrepl.LSN
	// Tables is the published table set.
	Tables []string
	// Seed is set when Prepare seeded the replica.
	Seed *SeedResult
}

// ErrReseedRequired is returned when the replica cannot resume from its slot
// and re-seeding would skip events.
var ErrReseedRequired = errors.New("replica: the replica cannot resume and needs a re-seed")

// startAction is what Prepare does with the replica.
type startAction int

const (
	actionResume startAction = iota
	actionSeed
	actionReseed
	// actionRedoSeed: a seed started, created its slot and did not finish.
	// Nothing was emitted from that slot, so it is dropped and the seed runs
	// again without permission.
	actionRedoSeed
)

// startState is the durable state Prepare decides on.
type startState struct {
	slotExists   bool
	statePresent bool
	// foreignOrigin: the replica was seeded from a different primary cluster
	// (its system identifier differs). Its LSN is meaningless here, and the
	// LSN guard would skip every commit below it.
	foreignOrigin bool
	// behindSlot: the slot has confirmed a position past the replica's. The
	// server never resends what a slot confirmed, so the commits in between
	// are gone — typically a replica restored from an older backup.
	behindSlot bool
	// slotInvalidated: the server invalidated the slot (wal_status=lost) —
	// max_slot_wal_keep_size let it drop WAL the slot still needed. The slot
	// row survives, but START_REPLICATION refuses it, and the commits it lost
	// are gone.
	slotInvalidated bool
	// seedPending: the replica carries the marker of an unfinished seed of
	// this slot.
	seedPending bool
	reseed      bool
}

// decideStart maps the durable state to an action.
//
//	slot  state
//	no    no     first start: seed
//	yes   yes    resume from the replica's position — unless the state comes
//	             from another cluster or stands behind the slot
//	yes   no     a seed of this slot did not finish (marker present): seed
//	             again; otherwise the replica was lost or reset while the
//	             slot kept going: re-seed, only with permission
//	no    yes    the slot was dropped while the replica stands at some LSN; a
//	             new slot starts later: re-seed, only with permission
//
// An invalidated slot exists but cannot be resumed from: it blocks the
// resume and asks for a re-seed. An unfinished seed is redone either way,
// since that drops the slot.
//
// Every refusal is the emergency path. A re-seed cannot know which commits
// happened between the replica's state and the new slot, so it cannot emit
// their events; it has to be a decision someone took, not something the
// adapter does on its own after a restart.
func decideStart(s startState) (startAction, error) {
	const hint = " Set SOURCE_REPLICA_RESEED=1 to re-seed; changes committed since the replica's " +
		"last position will then produce no events"
	switch {
	case !s.slotExists && !s.statePresent:
		return actionSeed, nil
	case s.slotExists && s.statePresent && !s.foreignOrigin && !s.behindSlot && !s.slotInvalidated:
		return actionResume, nil
	case s.slotExists && !s.statePresent && s.seedPending:
		return actionRedoSeed, nil
	case s.reseed:
		return actionReseed, nil
	case s.slotExists && s.slotInvalidated:
		return 0, fmt.Errorf("%w: the server invalidated the replication slot (wal_status=%s): the WAL it "+
			"required was recycled (max_slot_wal_keep_size), so the changes committed since its last "+
			"confirmed position are no longer in the log."+hint, ErrReseedRequired, walStatusLost)
	case s.slotExists && s.statePresent && s.foreignOrigin:
		return 0, fmt.Errorf("%w: the replica was seeded from a different PostgreSQL cluster than "+
			"this primary (system identifiers differ), so its position means nothing here."+hint, ErrReseedRequired)
	case s.slotExists && s.statePresent:
		return 0, fmt.Errorf("%w: the replication slot has confirmed a position past the replica's "+
			"(the replica was likely restored from an older copy); the commits in between are no "+
			"longer in the log."+hint, ErrReseedRequired)
	case s.slotExists:
		return 0, fmt.Errorf("%w: the replication slot exists but the replica holds no position "+
			"(lost or reset)."+hint, ErrReseedRequired)
	default:
		return 0, fmt.Errorf("%w: the replica holds a position but its replication slot is gone, "+
			"so the changes after that position are no longer in the log."+hint, ErrReseedRequired)
	}
}

// Prepare checks the replica against the primary, provisions its bookkeeping,
// makes sure the publication covers the replica's table set, and then either
// resumes or seeds.
//
// The publication is created before any slot: pgoutput resolves publications
// with the catalogue as of the change it decodes, so a slot older than its
// publication fails on the first change.
func Prepare(ctx context.Context, cfg PrepareConfig) (Prepared, error) {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	var out Prepared

	// Before anything writes: a seed truncates every table of the replica.
	if err := verifyDistinct(ctx, cfg.Primary, cfg.Replica); err != nil {
		return out, err
	}
	if err := VerifySchemaMatch(ctx, cfg.Primary, cfg.Replica); err != nil {
		return out, err
	}
	if err := Provision(ctx, cfg.Replica); err != nil {
		return out, err
	}

	tables, err := PublishedTables(ctx, cfg.Primary)
	if err != nil {
		return out, err
	}
	replicaTables, err := PublishedTables(ctx, cfg.Replica)
	if err != nil {
		return out, err
	}
	if !slices.Equal(tables, replicaTables) {
		return out, fmt.Errorf("%w: the table sets differ although the version markers match "+
			"(primary %d tables, replica %d)", ErrSchemaMismatch, len(tables), len(replicaTables))
	}
	out.Tables = tables

	if err := ensurePublication(ctx, cfg.Primary, cfg.Publication, tables, log); err != nil {
		return out, err
	}

	slotExists, confirmed, walStatus, err := slotPosition(ctx, cfg.Primary, cfg.SlotName)
	if err != nil {
		return out, err
	}
	lsn, statePresent, err := ReadState(ctx, cfg.Replica)
	if err != nil {
		return out, err
	}
	pending, err := seedPending(ctx, cfg.Replica, cfg.SlotName)
	if err != nil {
		return out, err
	}
	st := startState{slotExists: slotExists, statePresent: statePresent, seedPending: pending, reseed: cfg.Reseed,
		slotInvalidated: slotExists && walStatus == walStatusLost}
	if statePresent {
		origin, err := ReadOrigin(ctx, cfg.Replica)
		if err != nil {
			return out, err
		}
		sysID, err := primarySystemID(ctx, cfg.PrimaryReplURI)
		if err != nil {
			return out, err
		}
		st.foreignOrigin = origin != sysID
		st.behindSlot = slotExists && confirmed > lsn
	}
	action, err := decideStart(st)
	if err != nil {
		return out, err
	}

	switch action {
	case actionResume:
		if walStatus == walStatusUnreserved {
			log.Warn("replica: the replication slot is past max_slot_wal_keep_size and no longer reserved; "+
				"the next checkpoint may invalidate it, and resuming then needs a re-seed",
				"slot", cfg.SlotName, "wal_status", walStatus)
		}
		log.Info("replica: resuming", "slot", cfg.SlotName, "lsn", lsn)
		out.StartLSN = lsn
		return out, nil
	case actionReseed:
		log.Error("replica: RE-SEEDING on SOURCE_REPLICA_RESEED=1 — changes committed between the "+
			"replica's last position and the new slot produce NO events",
			"slot", cfg.SlotName, "slot_existed", slotExists, "replica_lsn", lsn, "replica_had_state", statePresent)
		if slotExists {
			if _, err := cfg.Primary.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, cfg.SlotName); err != nil {
				return out, fmt.Errorf("replica: drop slot %q for re-seed: %w", cfg.SlotName, err)
			}
		}
	case actionRedoSeed:
		log.Warn("replica: the previous seed did not finish — dropping its slot and seeding again", "slot", cfg.SlotName)
		if _, err := cfg.Primary.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, cfg.SlotName); err != nil {
			return out, fmt.Errorf("replica: drop slot %q of the unfinished seed: %w", cfg.SlotName, err)
		}
	case actionSeed:
		log.Info("replica: no slot and no replica state — seeding", "slot", cfg.SlotName)
	}

	res, err := Seed(ctx, SeedConfig{
		PrimaryReplURI: cfg.PrimaryReplURI,
		Primary:        cfg.Primary,
		Replica:        cfg.Replica,
		SlotName:       cfg.SlotName,
		Tables:         tables,
		Workers:        cfg.SeedWorkers,
		Logger:         log,
	})
	if err != nil {
		return out, err
	}
	out.StartLSN = res.ConsistentPoint
	out.Seed = &res
	return out, nil
}

// wal_status values of pg_replication_slots that Prepare reacts to.
// "reserved" and "extended" are healthy.
const (
	// walStatusUnreserved: the slot's WAL exceeds max_slot_wal_keep_size and
	// is no longer reserved — still readable, but removable at the next
	// checkpoint.
	walStatusUnreserved = "unreserved"
	// walStatusLost: the WAL is gone and the slot is invalidated.
	walStatusLost = "lost"
)

// slotPosition reports whether the slot exists, its confirmed_flush_lsn (0
// while it has confirmed nothing) and its wal_status ("" while it has
// reserved no WAL yet).
func slotPosition(ctx context.Context, q Querier, slot string) (bool, pglogrepl.LSN, string, error) {
	var confirmed, walStatus *string
	err := q.QueryRow(ctx,
		`SELECT confirmed_flush_lsn::text, wal_status FROM pg_replication_slots WHERE slot_name = $1`,
		slot).Scan(&confirmed, &walStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, 0, "", nil
	}
	if err != nil {
		return false, 0, "", fmt.Errorf("replica: check slot %q: %w", slot, err)
	}
	status := ""
	if walStatus != nil {
		status = *walStatus
	}
	if confirmed == nil {
		return true, 0, status, nil
	}
	lsn, err := pglogrepl.ParseLSN(*confirmed)
	if err != nil {
		return false, 0, "", fmt.Errorf("replica: parse confirmed_flush_lsn %q of slot %q: %w", *confirmed, slot, err)
	}
	return true, lsn, status, nil
}

// primarySystemID returns the primary cluster's system identifier, read with
// IDENTIFY_SYSTEM over a short-lived replication connection.
func primarySystemID(ctx context.Context, replURI string) (string, error) {
	c, err := pgconn.Connect(ctx, replURI)
	if err != nil {
		return "", fmt.Errorf("replica: replication connect: %w", err)
	}
	defer c.Close(context.Background())
	sys, err := pglogrepl.IdentifySystem(ctx, c)
	if err != nil {
		return "", fmt.Errorf("replica: identify primary: %w", err)
	}
	return sys.SystemID, nil
}

// ensurePublication creates the publication for tables, or aligns an existing
// one's table set with them.
func ensurePublication(ctx context.Context, pool *pgxpool.Pool, name string, tables []string, log *slog.Logger) error {
	ident := pgx.Identifier{name}.Sanitize()
	var exists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, name).Scan(&exists); err != nil {
		return fmt.Errorf("replica: check publication %q: %w", name, err)
	}
	if !exists {
		if _, err := pool.Exec(ctx, "CREATE PUBLICATION "+ident+" FOR TABLE "+quoteList(tables)); err != nil {
			return fmt.Errorf("replica: create publication %q: %w", name, err)
		}
		log.Info("replica: publication created", "publication", name, "tables", len(tables))
		return nil
	}
	rows, err := pool.Query(ctx,
		`SELECT tablename::text FROM pg_publication_tables WHERE pubname = $1 ORDER BY 1`, name)
	if err != nil {
		return fmt.Errorf("replica: read publication %q: %w", name, err)
	}
	have, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("replica: read publication %q: %w", name, err)
	}
	// Compared in Go's order: the query sorts in the database's collation,
	// which need not agree with PublishedTables.
	slices.Sort(have)
	if slices.Equal(have, slices.Sorted(slices.Values(tables))) {
		return nil
	}
	if _, err := pool.Exec(ctx, "ALTER PUBLICATION "+ident+" SET TABLE "+quoteList(tables)); err != nil {
		return fmt.Errorf("replica: align publication %q: %w", name, err)
	}
	log.Info("replica: publication table set aligned", "publication", name, "was", len(have), "now", len(tables))
	return nil
}

func seedPending(ctx context.Context, q Querier, slot string) (bool, error) {
	var pending bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+seedPendTable+` WHERE slot = $1)`, slot).Scan(&pending); err != nil {
		return false, fmt.Errorf("replica: read seed marker: %w", err)
	}
	return pending, nil
}

// ErrSameDatabase is returned when the replica DSN names the primary's own
// database.
var ErrSameDatabase = errors.New("replica: SOURCE_REPLICA_URI names the primary's own database")

// sameDatabaseLock is the advisory lock key verifyDistinct probes with.
const sameDatabaseLock int64 = 0x6161737265706c31

// verifyDistinct refuses a replica that is the primary's own database: the
// seed truncates every table of the replica, so a DSN that differs from the
// primary's only by a slip in the database name would empty BaSyx.
//
// Host names and ports cannot decide it (one server is reachable under many),
// and the server's system identifier needs privileges. An advisory lock can:
// advisory locks are scoped to a database, so an exclusive lock on the
// replica conflicts with a shared one held on the primary exactly when both
// are the same database. Shared locks never conflict with each other, so
// processes checking against the same primary at once do not either.
func verifyDistinct(ctx context.Context, primary, replica *pgxpool.Pool) error {
	pc, err := primary.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("replica: acquire primary connection: %w", err)
	}
	defer pc.Release()
	var ok bool
	if err := pc.QueryRow(ctx, `SELECT pg_try_advisory_lock_shared($1)`, sameDatabaseLock).Scan(&ok); err != nil {
		return fmt.Errorf("replica: probe lock on the primary: %w", err)
	}
	if !ok {
		return fmt.Errorf("replica: the probe lock on the primary is taken, so it cannot be checked " +
			"that the replica is a different database; retry")
	}
	defer func() {
		uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pc.Exec(uctx, `SELECT pg_advisory_unlock_shared($1)`, sameDatabaseLock)
	}()

	rc, err := replica.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("replica: acquire replica connection: %w", err)
	}
	defer rc.Release()
	if err := rc.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, sameDatabaseLock).Scan(&ok); err != nil {
		return fmt.Errorf("replica: probe lock on the replica: %w", err)
	}
	if !ok {
		return fmt.Errorf("%w (or another process is checking this replica right now); the replica must be "+
			"a database of its own, since a seed truncates all of its tables", ErrSameDatabase)
	}
	uctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = rc.Exec(uctx, `SELECT pg_advisory_unlock($1)`, sameDatabaseLock)
	return nil
}
