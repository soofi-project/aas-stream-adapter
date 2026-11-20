package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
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
)

// decideStart maps the two pieces of durable state to an action.
//
//	slot  state
//	no    no     first start: seed
//	yes   yes    resume from the replica's position
//	yes   no     the replica was lost, reset or never finished its seed while
//	             the slot kept going: re-seed, only with permission
//	no    yes    the slot was dropped while the replica stands at some LSN; a
//	             new slot starts later: re-seed, only with permission
//
// The two refusals are the emergency path. A re-seed cannot know which
// commits happened between the replica's state and the new slot, so it cannot
// emit their events; it has to be a decision someone took, not something the
// adapter does on its own after a restart.
func decideStart(slotExists, statePresent, reseed bool) (startAction, error) {
	switch {
	case !slotExists && !statePresent:
		return actionSeed, nil
	case slotExists && statePresent:
		return actionResume, nil
	case reseed:
		return actionReseed, nil
	case slotExists:
		return 0, fmt.Errorf("%w: the replication slot exists but the replica holds no position "+
			"(lost, reset, or a seed that did not finish). Set SOURCE_REPLICA_RESEED=1 to re-seed; "+
			"changes committed since the replica's last position will then produce no events",
			ErrReseedRequired)
	default:
		return 0, fmt.Errorf("%w: the replica holds a position but its replication slot is gone, "+
			"so the changes after that position are no longer in the log. Set SOURCE_REPLICA_RESEED=1 "+
			"to re-seed; those changes will then produce no events", ErrReseedRequired)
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

	slotExists, err := slotExists(ctx, cfg.Primary, cfg.SlotName)
	if err != nil {
		return out, err
	}
	lsn, statePresent, err := ReadState(ctx, cfg.Replica)
	if err != nil {
		return out, err
	}
	action, err := decideStart(slotExists, statePresent, cfg.Reseed)
	if err != nil {
		return out, err
	}

	switch action {
	case actionResume:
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

func slotExists(ctx context.Context, q Querier, slot string) (bool, error) {
	var exists bool
	if err := q.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`, slot).Scan(&exists); err != nil {
		return false, fmt.Errorf("replica: check slot %q: %w", slot, err)
	}
	return exists, nil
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
	if slices.Equal(have, tables) {
		return nil
	}
	if _, err := pool.Exec(ctx, "ALTER PUBLICATION "+ident+" SET TABLE "+quoteList(tables)); err != nil {
		return fmt.Errorf("replica: align publication %q: %w", name, err)
	}
	log.Info("replica: publication table set aligned", "publication", name, "was", len(have), "now", len(tables))
	return nil
}
