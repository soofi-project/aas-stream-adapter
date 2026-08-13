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
// SetPosition runs in the final transaction only. A crash mid-seed then leaves
// entries behind but no position, so NeedsSeed reports "no index" and the next
// start scans over them — correct, because last-writer-wins makes the leftovers
// harmless. A position written early would claim a completeness the index does
// not have, and every element the scan had not yet reached would answer
// "unknown" while the index insisted it was current.
//
// The store should be opened with Options{NoSync: true} for the seed: a crash
// mid-seed means re-seeding regardless, so an fsync per batch buys nothing.
// Seed ends with Store.Sync, which flushes what NoSync deferred.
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
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	started := time.Now()

	var result SeedResult
	if err := pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()").Scan(&result.LSN); err != nil {
		return SeedResult{}, fmt.Errorf("identity: anchor seed at current WAL position: %w", err)
	}
	log.Info("identity: seeding index from a full scan", "anchor_lsn", result.LSN, "index", store.Path())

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

	// The final transaction, and the only one that writes the position. It is
	// deliberately separate rather than folded into the last batch: an empty
	// table has no last batch, and a table whose size is an exact multiple of
	// BatchSize ends on a page that read nothing.
	if err := store.Apply(func(w *Writer) error {
		return w.SetPosition(uint64(result.LSN))
	}); err != nil {
		return SeedResult{}, fmt.Errorf("identity: record seed position: %w", err)
	}

	// bbolt's Close does not flush what NoSync skipped, so without this a crash
	// right after the seed would lose batches the seed reported as written —
	// and the position, once written, says they are there.
	if err := store.Sync(); err != nil {
		return SeedResult{}, fmt.Errorf("identity: flush seeded index: %w", err)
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
		cursor   int64
		elements int64
		paths    int64
	)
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

		if err := store.Apply(func(w *Writer) error {
			w.FillPercent(SequentialFillPercent)
			for _, r := range batch {
				if err := w.PutElement(r.id, Element{SubmodelSurrogate: r.submodelID, RootID: r.rootID}); err != nil {
					return err
				}
				if r.id == r.rootID {
					if err := w.PutElementPath(r.id, r.idShortPath); err != nil {
						return err
					}
					paths++
				}
			}
			return nil
		}); err != nil {
			return 0, 0, fmt.Errorf("identity: write elements after %d: %w", cursor, err)
		}

		elements += int64(len(batch))
		cursor = batch[len(batch)-1].id

		if len(batch) < cfg.BatchSize {
			break
		}
	}
	return elements, paths, nil
}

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
// Zero is returned, without an error, both when the slot does not exist yet
// (nothing has been reserved, so nothing can be behind it) and when
// restart_lsn is NULL (a slot that has reserved no WAL). Either way the
// comparison in NeedsSeed cannot fire, which is right: the reason to re-seed in
// those cases, if there is one, is the index's own state.
func SlotRestartLSN(ctx context.Context, pool *pgxpool.Pool, slotName string) (pglogrepl.LSN, error) {
	if pool == nil {
		return 0, errors.New("identity: SlotRestartLSN needs a connection pool")
	}
	var raw *string
	err := pool.QueryRow(ctx,
		`SELECT restart_lsn::text FROM pg_replication_slots WHERE slot_name = $1`,
		slotName,
	).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("identity: read restart_lsn of slot %q: %w", slotName, err)
	}
	if raw == nil {
		return 0, nil
	}
	lsn, err := pglogrepl.ParseLSN(*raw)
	if err != nil {
		return 0, fmt.Errorf("identity: parse restart_lsn %q of slot %q: %w", *raw, slotName, err)
	}
	return lsn, nil
}
