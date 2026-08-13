//go:build integration

package submodel

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// TestPostgresSubmodel_BacklogIsAddressedAsOfItsOwnCommit is the whole story
// against a real database.
//
// Both transactions are committed while the adapter is not streaming, so the
// backlog is processed against a database that has already moved on — the
// situation in which a live identity query is guaranteed to answer wrongly:
//
//	tx A: UPDATE property_element  … (a value-only PATCH; carries no address)
//	tx B: UPDATE submodel_element SET idshort_path = 'Renamed' …
//
// tx A's event must carry BatteryLevel, the path as of tx A, even though by the
// time it is processed no row anywhere in the database says so any more. It can,
// because the index was seeded before either write and is advanced one
// transaction at a time as the events are emitted.
func TestPostgresSubmodel_BacklogIsAddressedAsOfItsOwnCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	// urn:sm:nulltest with a top-level Property "BatteryLevel" (id=5).
	setupMonitoredSchema(ctx, t, pool)

	// New creates the slot and, finding no index, seeds one from a full scan —
	// so the index knows BatteryLevel before either write below happens.
	a, err := New(ctx, Config{
		ReplURI:         conns.ReplURI,
		QueryURI:        conns.QueryURI,
		SlotName:        "identity_index_itest_slot",
		PublicationName: "identity_index_itest_pub",
		IndexDir:        t.TempDir(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { a.Close() })

	if path, found, err := a.index.ElementPath(5); err != nil || !found || path != "BatteryLevel" {
		t.Fatalf("seeded path for element 5 = (%q, %v, %v), want (\"BatteryLevel\", true, nil)", path, found, err)
	}

	// tx A: the value-only PATCH. Its WAL record carries the new value and no
	// address at all.
	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 99 WHERE id = 5`); err != nil {
		t.Fatalf("tx A: %v", err)
	}
	// tx B: the rename. It rewrites idshort_path in place, so after this commit
	// nothing in the database remembers what tx A's element was called.
	if _, err := pool.Exec(ctx, `UPDATE submodel_element SET idshort_path = 'Renamed', id_short = 'Renamed' WHERE id = 5`); err != nil {
		t.Fatalf("tx B: %v", err)
	}

	// Only now does the adapter start reading, so it sees both commits as a
	// backlog against an already-renamed database.
	ch, err := a.Start(ctx, mirror.Checkpoint(nil))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	first := awaitNonCheckpointItem(t, ch, 60*time.Second)
	se, ok := first.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("first event is %T, want *event.SubmodelEvent", first.Event)
	}
	if se.Type != event.SmeUpdated {
		t.Fatalf("first event Type = %v, want SmeUpdated", se.Type)
	}
	if se.ElementIDShortPath != "BatteryLevel" {
		t.Errorf("tx A addressed as %q, want %q — it reports a change made before the rename",
			se.ElementIDShortPath, "BatteryLevel")
	}

	second := awaitNonCheckpointItem(t, ch, 60*time.Second)
	se2, ok := second.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("second event is %T, want *event.SubmodelEvent", second.Event)
	}
	if se2.ElementIDShortPath != "Renamed" {
		t.Errorf("tx B addressed as %q, want %q", se2.ElementIDShortPath, "Renamed")
	}

	if n := a.IndexMisses(); n != 0 {
		t.Errorf("IndexMisses = %d, want 0 — nothing should have needed a live query", n)
	}
}

// A restart must resume the index, not rebuild it: persisting it is the entire
// point of it being on disk, and a full scan per deployment would be its own
// defect. Same directory, same slot, so the second New finds the file its
// predecessor left and the position it was maintained to.
func TestPostgresSubmodel_RestartResumesTheIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	setupMonitoredSchema(ctx, t, pool)

	dir := t.TempDir()
	cfg := Config{
		ReplURI:         conns.ReplURI,
		QueryURI:        conns.QueryURI,
		SlotName:        "identity_restart_itest_slot",
		PublicationName: "identity_restart_itest_pub",
		IndexDir:        dir,
	}

	first, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("first New: %v", err)
	}
	seeded, found, err := first.index.Position()
	if err != nil || !found {
		t.Fatalf("position after seed = (%d, %v, %v)", seeded, found, err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	second, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("second New: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	resumed, found, err := second.index.Position()
	if err != nil || !found {
		t.Fatalf("position after restart = (%d, %v, %v)", resumed, found, err)
	}
	if resumed != seeded {
		t.Errorf("position = %d, want the first run's %d — the restart re-seeded instead of resuming", resumed, seeded)
	}
}

// The crash window reconcileIndex recovers: the broker checkpoint is ahead of
// the index (a transaction's checkpoint was durably stored but its index write
// never landed). Start must re-seed from a full scan instead of streaming on a
// silently stale index.
func TestPostgresSubmodel_StartReconcilesAnIndexBehindTheCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	setupMonitoredSchema(ctx, t, pool)

	a, err := New(ctx, Config{
		ReplURI:         conns.ReplURI,
		QueryURI:        conns.QueryURI,
		SlotName:        "identity_reconcile_itest_slot",
		PublicationName: "identity_reconcile_itest_pub",
		IndexDir:        t.TempDir(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { a.Close() })

	// Move the checkpoint ahead of the index position, as a crash between the
	// broker's durable checkpoint store and the index write would leave it. The
	// index still holds its seed position; the write below then advances the
	// real WAL past it, and the checkpoint is taken from that newer position.
	seedLSN, found, err := a.index.Position()
	if err != nil || !found {
		t.Fatalf("index position = (%d, %v, %v)", seedLSN, found, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 99 WHERE id = 5`); err != nil {
		t.Fatalf("write past the seed anchor: %v", err)
	}
	var checkpointLSN pglogrepl.LSN
	if err := pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()`).Scan(&checkpointLSN); err != nil {
		t.Fatalf("read current WAL position: %v", err)
	}
	if uint64(checkpointLSN) <= seedLSN {
		t.Fatalf("checkpoint %d not ahead of seed position %d", checkpointLSN, seedLSN)
	}

	if _, err := a.Start(ctx, mirror.Checkpoint(cdc.LSNToCheckpoint(checkpointLSN))); err != nil {
		t.Fatalf("Start with a checkpoint ahead of the index: %v", err)
	}

	// The recovery must have re-seeded, so the index now covers at least the
	// checkpoint rather than still claiming the stale seed position.
	pos, found, err := a.index.Position()
	if err != nil || !found {
		t.Fatalf("index position after reconcile = (%d, %v, %v)", pos, found, err)
	}
	if pos < uint64(checkpointLSN) {
		t.Errorf("index position after reconcile = %d, want at least the checkpoint %d — the re-seed did not advance past it", pos, checkpointLSN)
	}
}
