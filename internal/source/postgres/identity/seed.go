package identity

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/scanner"
)

// DefaultSeedBatchSize is the number of element rows read and written per
// transaction. Large enough that the per-transaction cost disappears against
// ~14.6M rows, small enough that neither the result set nor the bbolt write
// transaction has to be held whole in memory.
const DefaultSeedBatchSize = 10_000

// SeedConfig configures the cold-start scan.
type SeedConfig struct {
	// SubmodelElementTable defaults to scanner.DefaultSubmodelElementTable.
	SubmodelElementTable string
	// SubmodelTable defaults to scanner.DefaultSubmodelTable.
	SubmodelTable string
	// BatchSize defaults to DefaultSeedBatchSize.
	BatchSize int
	// Logger receives progress and the final duration. Defaults to
	// slog.Default() when nil.
	Logger *slog.Logger
}

// SeedResult reports what one seed covered.
type SeedResult struct {
	// LSN is the position the scan was anchored at, and the position the index
	// is maintained to once the seed completes.
	LSN pglogrepl.LSN
	// Elements is the number of element records written.
	Elements int64
	// Paths is the number of idShort paths written — one per root element, so
	// always at most Elements.
	Paths int64
	// Submodels is the number of submodel identifiers written.
	Submodels int64
	// Duration is wall-clock time for the whole scan. It is the number that
	// decides whether a re-seed is an operational event or a non-event, so it
	// is reported rather than only logged.
	Duration time.Duration
}

// Seed fills the index from a full scan of the repository, anchored at a WAL
// position from which streaming can then continue.
//
// # Why the anchor is taken first
//
// pg_current_wal_lsn() is read before any row. The scan therefore also sees
// rows committed after the anchor, and WAL replay from the anchor re-applies
// them: an overlap. That is harmless, because every write here is
// last-writer-wins — replaying a row the scan already wrote produces the same
// entry. Anchoring after the scan would instead leave a gap: changes committed
// during the scan would be neither scanned nor replayed, and nothing later can
// recover them.
//
// # Why the position is written last
//
// Any position a previous run left is cleared before the first entry is
// touched, and the new one is written in the final transaction only. A crash at
// any point in between therefore leaves entries behind but no position, so
// NeedsSeed reports "no index" and the next start scans over them — correct,
// because last-writer-wins makes the leftovers harmless. A position standing
// over a half-finished index would claim a completeness it does not have, and
// every element the scan had not yet reached would answer "unknown" while the
// index insisted it was current.
//
// The store should be opened with Options{NoSync: true} for the seed: a crash
// mid-seed means re-seeding regardless, so an fsync per batch buys nothing.
// Seed calls Store.Sync twice — once after the entries and once after the
// position — because NoSync writes the pages but does not flush them, and the
// position must not be able to reach the disk ahead of what it vouches for.
func Seed(ctx context.Context, pool *pgxpool.Pool, store *Store, cfg SeedConfig) (SeedResult, error) {
	if pool == nil {
		return SeedResult{}, errors.New("identity: seed needs a connection pool")
	}
	if store == nil {
		return SeedResult{}, errors.New("identity: seed needs an open store")
	}
	if cfg.SubmodelElementTable == "" {
		cfg.SubmodelElementTable = scanner.DefaultSubmodelElementTable
	}
	if cfg.SubmodelTable == "" {
		cfg.SubmodelTable = scanner.DefaultSubmodelTable
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = DefaultSeedBatchSize
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	log := cfg.Logger

	started := time.Now()

	var result SeedResult
	if err := pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()").Scan(&result.LSN); err != nil {
		return SeedResult{}, fmt.Errorf("identity: anchor seed at current WAL position: %w", err)
	}
	log.Info("identity: seeding index from a full scan", "anchor_lsn", result.LSN, "index", store.Path())

	// Drop any position a previous run left, before the first entry is
	// overwritten. Without this the "crash mid-seed leaves no position" rule
	// would hold on a first seed only: a re-seed that died halfway would leave
	// the old position standing over half-rewritten entries, and the next start
	// would resume from it instead of scanning again.
	if err := store.Apply(func(w *Writer) error { return w.ClearPosition() }); err != nil {
		return SeedResult{}, fmt.Errorf("identity: clear previous seed position: %w", err)
	}

	submodels, err := seedSubmodels(ctx, pool, store, cfg)
	if err != nil {
		return SeedResult{}, err
	}
	result.Submodels = submodels

	elements, paths, err := seedElements(ctx, pool, store, cfg)
	if err != nil {
		return SeedResult{}, err
	}
	result.Elements, result.Paths = elements, paths

	// Every entry reaches the disk before the position that vouches for them.
	// NoSync leaves the pages written but unflushed, and the order in which the
	// operating system flushes them is its own business — so writing the
	// position first and syncing once afterwards would allow a crash to land
	// the position while entries were still in the page cache. That is the
	// exact state this ordering exists to make impossible: an index claiming
	// completeness it does not have.
	if err := store.Sync(); err != nil {
		return SeedResult{}, fmt.Errorf("identity: flush seeded entries: %w", err)
	}

	// The final transaction, and the only one that writes the position. It is
	// deliberately separate rather than folded into the last batch: an empty
	// table has no last batch, and a table whose size is an exact multiple of
	// BatchSize ends on a page that read nothing.
	if err := store.Apply(func(w *Writer) error {
		return w.SetPosition(uint64(result.LSN))
	}); err != nil {
		return SeedResult{}, fmt.Errorf("identity: record seed position: %w", err)
	}
	if err := store.Sync(); err != nil {
		return SeedResult{}, fmt.Errorf("identity: flush seed position: %w", err)
	}

	result.Duration = time.Since(started)
	log.Info("identity: index seeded",
		"anchor_lsn", result.LSN,
		"elements", result.Elements,
		"paths", result.Paths,
		"submodels", result.Submodels,
		"duration", result.Duration)
	return result, nil
}

// seedSubmodels fills the submodel bucket in one pass. There is one row per
// submodel — ~240k against ~14.6M elements in the evaluation dataset — so
// paginating it would add a cursor for no gain.
func seedSubmodels(ctx context.Context, pool *pgxpool.Pool, store *Store, cfg SeedConfig) (int64, error) {
	rows, err := pool.Query(ctx, fmt.Sprintf(
		`SELECT id, submodel_identifier FROM %s ORDER BY id`, cfg.SubmodelTable))
	if err != nil {
		return 0, fmt.Errorf("identity: query submodels: %w", err)
	}
	defer rows.Close()

	type submodelRow struct {
		id         int64
		identifier string
	}
	var batch []submodelRow
	for rows.Next() {
		var r submodelRow
		if err := rows.Scan(&r.id, &r.identifier); err != nil {
			return 0, fmt.Errorf("identity: scan submodel row: %w", err)
		}
		batch = append(batch, r)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("identity: iterate submodels: %w", err)
	}

	if err := store.Apply(func(w *Writer) error {
		w.FillPercent(SequentialFillPercent)
		for _, r := range batch {
			if err := w.PutSubmodel(r.id, r.identifier); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return 0, fmt.Errorf("identity: write submodels: %w", err)
	}
	return int64(len(batch)), nil
}

// seedElements fills the element and path buckets, paginated on the primary
// key. Keyset pagination rather than one big query because a single result set
// over ~14.6M rows is materialised somewhere — in the client if pgx buffers it,
// in the server if it sorts — and that cost has already been paid once, in the
// MongoDB listing path that materialised a whole collection.
//
// ORDER BY id is not cosmetic. It is what the cursor pages on, and ascending
// keys are what makes FillPercent(SequentialFillPercent) worth setting: bbolt
// then fills pages instead of splitting each one half empty.
//
// Paths are written for root elements only (id == root). The adapter resolves
// any change to its root element and rebuilds that, so a nested element's path
// is never the one an event carries; storing them all would be ~14.6M entries
// instead of ~1M.
func seedElements(ctx context.Context, pool *pgxpool.Pool, store *Store, cfg SeedConfig) (int64, int64, error) {
	// root_sme_id is nullable — BaSyx Go leaves it NULL on some top-level
	// elements and points it at the top-level ancestor otherwise — so the root
	// is COALESCE(root_sme_id, id). submodel_id and idshort_path are NOT NULL,
	// and idshort_path already carries the full AASd-128 bracket notation, so
	// no parent chain has to be walked.
	query := fmt.Sprintf(`
		SELECT se.id, se.submodel_id, COALESCE(se.root_sme_id, se.id), se.idshort_path
		FROM %s se
		WHERE se.id > $1
		ORDER BY se.id
		LIMIT $2
	`, cfg.SubmodelElementTable)

	type elementRow struct {
		id          int64
		submodelID  int64
		rootID      int64
		idShortPath string
	}

	var (
		cursor       int64
		elements     int64
		paths        int64
		nextProgress int64
	)
	log := cfg.Logger
	for {
		rows, err := pool.Query(ctx, query, cursor, cfg.BatchSize)
		if err != nil {
			return 0, 0, fmt.Errorf("identity: query elements after %d: %w", cursor, err)
		}
		batch := make([]elementRow, 0, cfg.BatchSize)
		for rows.Next() {
			var r elementRow
			if err := rows.Scan(&r.id, &r.submodelID, &r.rootID, &r.idShortPath); err != nil {
				rows.Close()
				return 0, 0, fmt.Errorf("identity: scan element row: %w", err)
			}
			batch = append(batch, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return 0, 0, fmt.Errorf("identity: iterate elements after %d: %w", cursor, err)
		}
		rows.Close()

		if len(batch) == 0 {
			break
		}

		var batchPaths int64
		if err := store.Apply(func(w *Writer) error {
			w.FillPercent(SequentialFillPercent)
			batchPaths = 0
			for _, r := range batch {
				if err := w.PutElement(r.id, Element{SubmodelSurrogate: r.submodelID, RootID: r.rootID}); err != nil {
					return err
				}
				if r.id == r.rootID {
					if err := w.PutElementPath(r.id, r.idShortPath); err != nil {
						return err
					}
					batchPaths++
				}
			}
			return nil
		}); err != nil {
			return 0, 0, fmt.Errorf("identity: write elements after %d: %w", cursor, err)
		}

		elements += int64(len(batch))
		paths += batchPaths
		cursor = batch[len(batch)-1].id

		// A full scan runs for minutes; without this it is indistinguishable
		// from a hang, and the one thing an operator watching a cold start needs
		// is evidence that it is moving.
		if elements/progressEvery != nextProgress {
			nextProgress = elements / progressEvery
			log.Info("identity: seeding", "elements", elements, "paths", paths, "last_id", cursor)
		}

		if len(batch) < cfg.BatchSize {
			break
		}
	}
	return elements, paths, nil
}

// progressEvery is how many element rows pass between progress log lines.
const progressEvery = 1_000_000

// SeedReason says why a seed is needed. The empty value means no seed.
type SeedReason string

const (
	// SeedNotNeeded is the reason reported alongside false.
	SeedNotNeeded SeedReason = ""
	// SeedNoIndex: nothing has ever been applied — a first start, or a start
	// after a seed that crashed before it recorded its position.
	SeedNoIndex SeedReason = "no-index"
	// SeedCorruptIndex: the stored position cannot be decoded. The file is
	// damaged or was written by an incompatible version; guessing at it would
	// resume from a position nobody can vouch for.
	SeedCorruptIndex SeedReason = "corrupt-index"
	// SeedBehindSlot: the index is further back than the replication slot's
	// restart position, so the WAL that would let it catch up incrementally has
	// already been recycled. A scan is the only way forward.
	SeedBehindSlot SeedReason = "behind-slot"
)

// NeedsSeed decides whether the index has to be rebuilt from a scan.
//
// The slot position is a parameter rather than a query so the decision stays
// pure and testable without a database; SlotRestartLSN supplies it.
//
// An ordinary restart must come out false. Persisting the index is the entire
// point of it being on disk, and a full scan per deployment would be its own
// defect.
func NeedsSeed(store *Store, slotRestartLSN pglogrepl.LSN) (bool, SeedReason, error) {
	if store == nil {
		return false, SeedNotNeeded, errors.New("identity: NeedsSeed needs an open store")
	}
	pos, found, err := store.Position()
	if errors.Is(err, ErrCorruptRecord) {
		return true, SeedCorruptIndex, nil
	}
	if err != nil {
		return false, SeedNotNeeded, err
	}
	if !found {
		return true, SeedNoIndex, nil
	}
	if pglogrepl.LSN(pos) < slotRestartLSN {
		return true, SeedBehindSlot, nil
	}
	return false, SeedNotNeeded, nil
}

// SlotRestartLSN reports the position a replication slot can still be resumed
// from — the oldest WAL the server keeps for it.
//
// The boolean is false when there is no such position: the slot does not exist,
// or it exists with restart_lsn NULL because it has reserved no WAL yet. That
// is not the same as a restart position of zero, and the caller must not pass
// it to NeedsSeed as one. An absent slot is the *strongest* reason to re-seed,
// not a neutral one: the streamer will create a fresh slot reserving WAL from
// now, so everything committed between the index's position and now is in no
// log the adapter will ever read. A caller in that situation should compare the
// index against the position its new slot starts at, not against zero — zero
// would report the gap as an uninterrupted stream.
func SlotRestartLSN(ctx context.Context, pool *pgxpool.Pool, slotName string) (pglogrepl.LSN, bool, error) {
	if pool == nil {
		return 0, false, errors.New("identity: SlotRestartLSN needs a connection pool")
	}
	var raw *string
	err := pool.QueryRow(ctx,
		`SELECT restart_lsn::text FROM pg_replication_slots WHERE slot_name = $1`,
		slotName,
	).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("identity: read restart_lsn of slot %q: %w", slotName, err)
	}
	if raw == nil {
		return 0, false, nil
	}
	lsn, err := pglogrepl.ParseLSN(*raw)
	if err != nil {
		return 0, false, fmt.Errorf("identity: parse restart_lsn %q of slot %q: %w", *raw, slotName, err)
	}
	return lsn, true, nil
}
