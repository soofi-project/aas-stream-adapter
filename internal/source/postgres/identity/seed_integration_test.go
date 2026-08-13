//go:build integration

package identity

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// setupSeedSchema builds the subset of BaSyx Go's schema the seed reads, with
// the nullability upstream declares: submodel_id and idshort_path are NOT NULL,
// root_sme_id is not — which is why the query coalesces it against the id.
//
// The fixture deliberately contains both shapes of root element BaSyx writes
// (root_sme_id NULL and root_sme_id pointing at itself) plus a
// SubmodelElementList child whose root_sme_id points at its top-level ancestor,
// because the path bucket is written for roots only and that is the row that
// must not produce one.
func setupSeedSchema(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	for _, stmt := range []string{
		`DROP TABLE IF EXISTS submodel_element, submodel CASCADE`,
		`CREATE TABLE submodel (
			id                  BIGSERIAL PRIMARY KEY,
			submodel_identifier varchar(2048) UNIQUE NOT NULL,
			id_short            varchar(128)
		)`,
		`CREATE TABLE submodel_element (
			id            BIGSERIAL PRIMARY KEY,
			submodel_id   BIGINT NOT NULL REFERENCES submodel(id) ON DELETE CASCADE,
			root_sme_id   BIGINT REFERENCES submodel_element(id) ON DELETE CASCADE,
			parent_sme_id BIGINT REFERENCES submodel_element(id) ON DELETE CASCADE,
			id_short      varchar(128),
			model_type    int NOT NULL,
			idshort_path  TEXT NOT NULL
		)`,
		`INSERT INTO submodel (id, submodel_identifier, id_short) VALUES
			(1, 'urn:sm:seed:one', 'One'),
			(2, 'urn:sm:seed:two', 'Two')`,
		// A top-level Property with root_sme_id NULL.
		`INSERT INTO submodel_element (id, submodel_id, root_sme_id, parent_sme_id, id_short, model_type, idshort_path)
		 VALUES (10, 1, NULL, NULL, 'BatteryLevel', 11, 'BatteryLevel')`,
		// A top-level SubmodelElementList that points root_sme_id at itself…
		`INSERT INTO submodel_element (id, submodel_id, root_sme_id, parent_sme_id, id_short, model_type, idshort_path)
		 VALUES (11, 1, 11, NULL, 'Measurements', 13, 'Measurements')`,
		// …and its child, whose bracket-notation path is already complete in
		// the column and whose root is the list, not itself.
		`INSERT INTO submodel_element (id, submodel_id, root_sme_id, parent_sme_id, id_short, model_type, idshort_path)
		 VALUES (12, 1, 11, 11, NULL, 11, 'Measurements[0]')`,
		// A second submodel, so the submodel bucket has more than one entry to
		// resolve surrogates against.
		`INSERT INTO submodel_element (id, submodel_id, root_sme_id, parent_sme_id, id_short, model_type, idshort_path)
		 VALUES (20, 2, 20, NULL, 'Temperature', 11, 'Temperature')`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup: %v\nstatement: %s", err, stmt)
		}
	}
}

func openSeedStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "identity.db"), Options{NoSync: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestSeedFillsEveryBucket(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()
	setupSeedSchema(ctx, t, pool)

	store := openSeedStore(t)

	// A batch size smaller than the fixture, so the keyset cursor actually
	// pages rather than reading everything in one go.
	result, err := Seed(ctx, pool, store, SeedConfig{BatchSize: 2})
	if err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if result.Elements != 4 || result.Paths != 3 || result.Submodels != 2 {
		t.Errorf("Seed = %d elements, %d paths, %d submodels; want 4, 3, 2",
			result.Elements, result.Paths, result.Submodels)
	}
	// A zero anchor would be catastrophic and silent: replay would start at the
	// beginning of the WAL and the index would read as permanently behind the
	// slot. Every other assertion here compares against result.LSN, so all of
	// them would pass if the anchor had scanned as zero.
	if result.LSN == 0 {
		t.Fatal("Seed anchored at LSN 0; pg_current_wal_lsn() did not reach the result")
	}

	// Every element resolves, with the root the COALESCE is supposed to produce.
	for _, want := range []struct {
		id, submodel, root int64
	}{
		{10, 1, 10}, // root_sme_id NULL → the element is its own root
		{11, 1, 11},
		{12, 1, 11}, // the list child's root is the list
		{20, 2, 20},
	} {
		got, ok, err := store.Element(want.id)
		if err != nil || !ok {
			t.Errorf("Element(%d) = _, %v, %v; want found", want.id, ok, err)
			continue
		}
		if got.SubmodelSurrogate != want.submodel || got.RootID != want.root {
			t.Errorf("Element(%d) = %+v; want {%d %d}", want.id, got, want.submodel, want.root)
		}
	}

	// Paths for roots…
	for id, wantPath := range map[int64]string{
		10: "BatteryLevel",
		11: "Measurements",
		20: "Temperature",
	} {
		got, ok, err := store.ElementPath(id)
		if err != nil || !ok || got != wantPath {
			t.Errorf("ElementPath(%d) = %q, %v, %v; want %q", id, got, ok, err, wantPath)
		}
	}
	// …and none for the non-root child: the adapter rebuilds the root, so the
	// child's path is never the one an event carries, and storing it would cost
	// an entry per detail row.
	if got, ok, err := store.ElementPath(12); ok || err != nil {
		t.Errorf("ElementPath(12) = %q, %v, %v; want absent — 12 is not a root", got, ok, err)
	}

	for surrogate, wantID := range map[int64]string{1: "urn:sm:seed:one", 2: "urn:sm:seed:two"} {
		got, ok, err := store.SubmodelIdentifier(surrogate)
		if err != nil || !ok || got != wantID {
			t.Errorf("SubmodelIdentifier(%d) = %q, %v, %v; want %q", surrogate, got, ok, err, wantID)
		}
	}

	// The position is the anchor, so streaming resumes exactly where the scan
	// was taken — with overlap, never a gap.
	pos, ok, err := store.Position()
	if err != nil || !ok {
		t.Fatalf("Position() = _, %v, %v", ok, err)
	}
	if pglogrepl.LSN(pos) != result.LSN {
		t.Errorf("Position() = %s, want the anchor %s", pglogrepl.LSN(pos), result.LSN)
	}
	if result.Duration <= 0 {
		t.Error("Seed reported a non-positive duration")
	}
}

// The seed is last-writer-wins throughout, which is what makes the anchor's
// overlap with WAL replay harmless. Re-running it over changed data must
// therefore leave the index describing the data as it now is.
func TestSeedIsIdempotentAndOverwrites(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()
	setupSeedSchema(ctx, t, pool)

	store := openSeedStore(t)
	first, err := Seed(ctx, pool, store, SeedConfig{BatchSize: 2})
	if err != nil {
		t.Fatalf("first Seed: %v", err)
	}

	if _, err := pool.Exec(ctx,
		`UPDATE submodel_element SET idshort_path = 'BatteryLevelRenamed' WHERE id = 10`); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`UPDATE submodel SET submodel_identifier = 'urn:sm:seed:one:v2' WHERE id = 1`); err != nil {
		t.Fatalf("re-identify submodel: %v", err)
	}

	second, err := Seed(ctx, pool, store, SeedConfig{BatchSize: 2})
	if err != nil {
		t.Fatalf("second Seed: %v", err)
	}
	if second.Elements != first.Elements || second.Paths != first.Paths || second.Submodels != first.Submodels {
		t.Errorf("second seed counted %d/%d/%d, first %d/%d/%d (elements/paths/submodels)",
			second.Elements, second.Paths, second.Submodels,
			first.Elements, first.Paths, first.Submodels)
	}
	if second.LSN < first.LSN {
		t.Errorf("second anchor %s is before the first %s", second.LSN, first.LSN)
	}

	if got, _, _ := store.ElementPath(10); got != "BatteryLevelRenamed" {
		t.Errorf("ElementPath(10) = %q after re-seed; want the new path", got)
	}
	if got, _, _ := store.SubmodelIdentifier(1); got != "urn:sm:seed:one:v2" {
		t.Errorf("SubmodelIdentifier(1) = %q after re-seed; want the new identifier", got)
	}
	if pos, _, _ := store.Position(); pglogrepl.LSN(pos) != second.LSN {
		t.Errorf("Position() = %s after re-seed; want the second anchor %s", pglogrepl.LSN(pos), second.LSN)
	}
}

// The crash-safety story rests on one rule: no position until the scan is
// complete. A seed that fails partway must leave entries behind — harmless,
// they get overwritten — but nothing claiming they are complete. This holds it
// to that for both a first seed and a re-seed, where the stale position of the
// previous run is the thing that could survive.
func TestAFailedSeedLeavesNoPosition(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()
	setupSeedSchema(ctx, t, pool)

	store := openSeedStore(t)

	// The submodel pass succeeds and writes entries; the element pass then
	// fails on a table that does not exist — a seed that died halfway.
	failing := SeedConfig{SubmodelElementTable: "no_such_table", BatchSize: 2}
	if _, err := Seed(ctx, pool, store, failing); err == nil {
		t.Fatal("Seed over a missing element table succeeded; want an error")
	}
	if _, ok, _ := store.SubmodelIdentifier(1); !ok {
		t.Error("the submodel pass wrote nothing; the test is not exercising a partial seed")
	}
	if _, ok, err := store.Position(); ok || err != nil {
		t.Errorf("Position() = _, %v, %v after a failed seed; want not found", ok, err)
	}
	if seed, reason, _ := NeedsSeed(store, 0); !seed || reason != SeedNoIndex {
		t.Errorf("NeedsSeed after a failed seed = %v, %q; want true, %q", seed, reason, SeedNoIndex)
	}

	// Now the same over an index that already carries a position from a
	// completed run: the re-seed must clear it before it starts rewriting.
	if _, err := Seed(ctx, pool, store, SeedConfig{BatchSize: 2}); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if _, ok, _ := store.Position(); !ok {
		t.Fatal("a completed seed recorded no position")
	}
	if _, err := Seed(ctx, pool, store, failing); err == nil {
		t.Fatal("second failing Seed succeeded; want an error")
	}
	if _, ok, err := store.Position(); ok || err != nil {
		t.Errorf("Position() = _, %v, %v after a failed re-seed; want the previous position cleared", ok, err)
	}
}

// The keyset cursor pages until a short batch ends it, so the boundaries are
// where it can go wrong: an exact multiple of BatchSize ends on a page that
// reads nothing, one row over ends on a page of one, and an empty table must
// still leave a usable — merely empty — index with its position recorded.
func TestSeedBatchBoundaries(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	const batchSize = 4
	for _, tc := range []struct {
		name string
		rows int
	}{
		{"empty table", 0},
		{"one short of a batch", batchSize - 1},
		{"exactly one batch", batchSize},
		{"one over a batch", batchSize + 1},
		{"exactly two batches", 2 * batchSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupSeedSchema(ctx, t, pool)
			if _, err := pool.Exec(ctx, `DELETE FROM submodel_element`); err != nil {
				t.Fatalf("clear elements: %v", err)
			}
			for i := 0; i < tc.rows; i++ {
				idShort := fmt.Sprintf("Prop%03d", i)
				if _, err := pool.Exec(ctx,
					`INSERT INTO submodel_element (id, submodel_id, root_sme_id, id_short, model_type, idshort_path)
					 VALUES ($1, 1, $1, $2, 11, $3)`,
					100+i, idShort, idShort,
				); err != nil {
					t.Fatalf("insert row %d: %v", i, err)
				}
			}

			store := openSeedStore(t)
			result, err := Seed(ctx, pool, store, SeedConfig{BatchSize: batchSize})
			if err != nil {
				t.Fatalf("Seed: %v", err)
			}
			if result.Elements != int64(tc.rows) || result.Paths != int64(tc.rows) {
				t.Errorf("Seed = %d elements, %d paths; want %d, %d",
					result.Elements, result.Paths, tc.rows, tc.rows)
			}
			for i := 0; i < tc.rows; i++ {
				if _, ok, err := store.Element(int64(100 + i)); !ok || err != nil {
					t.Errorf("Element(%d) = _, %v, %v; want found", 100+i, ok, err)
				}
			}
			// Written even over an empty table: the position is what tells the
			// next start the index is complete, and an empty repository has a
			// complete, empty index.
			pos, ok, err := store.Position()
			if err != nil || !ok || pglogrepl.LSN(pos) != result.LSN {
				t.Errorf("Position() = %d, %v, %v; want the anchor %s", pos, ok, err, result.LSN)
			}
		})
	}
}

// SlotRestartLSN feeds NeedsSeed's behind-slot branch. An absent slot has to be
// reported as "no position" rather than as an error — a first start would
// otherwise fail on the absence of the very slot it is about to create — and it
// must be distinguishable from a real position, because zero would say "nothing
// is behind me" about the case where everything is.
func TestSlotRestartLSN(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	lsn, found, err := SlotRestartLSN(ctx, pool, "no_such_slot")
	if err != nil || found || lsn != 0 {
		t.Errorf("SlotRestartLSN(absent) = %s, %v, %v; want 0, false, nil", lsn, found, err)
	}

	if _, err := pool.Exec(ctx,
		`SELECT pg_create_logical_replication_slot('identity_seed_test', 'pgoutput')`); err != nil {
		t.Fatalf("create slot: %v", err)
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `SELECT pg_drop_replication_slot('identity_seed_test')`)
	}()

	lsn, found, err = SlotRestartLSN(ctx, pool, "identity_seed_test")
	if err != nil {
		t.Fatalf("SlotRestartLSN: %v", err)
	}
	if !found || lsn == 0 {
		t.Fatalf("SlotRestartLSN of a fresh slot = %s, %v; want the reserved position", lsn, found)
	}

	store := openSeedStore(t)
	if err := store.Apply(func(w *Writer) error { return w.SetPosition(uint64(lsn) - 1) }); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	seed, reason, err := NeedsSeed(store, lsn)
	if err != nil || !seed || reason != SeedBehindSlot {
		t.Errorf("NeedsSeed = %v, %q, %v; want true, %q, nil", seed, reason, err, SeedBehindSlot)
	}
}
