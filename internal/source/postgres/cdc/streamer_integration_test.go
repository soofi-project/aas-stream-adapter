//go:build integration

package cdc

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

const testSlotName = "test_slot"
const testPubName = "test_pub"

// setupTestTable creates a minimal test table with REPLICA IDENTITY FULL.
// The publication is created later by newTestStreamer with FOR TABLE test_wal.
func setupTestTable(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	for _, stmt := range []string{
		`DROP TABLE IF EXISTS test_wal`,
		`CREATE TABLE test_wal (id INT PRIMARY KEY, label TEXT, value INT)`,
		`ALTER TABLE test_wal REPLICA IDENTITY FULL`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup: %q: %v", stmt, err)
		}
	}
}

// dropTestTable cleans up so a subsequent test in the same DB can re-create.
func dropTestTable(ctx context.Context, pool *pgxpool.Pool) {
	_, _ = pool.Exec(ctx, `DROP TABLE IF EXISTS test_wal`)
}

// newTestStreamer creates a WalStreamer with the given URIs and test defaults,
// then creates the publication and slot. Caller must defer Close().
func newTestStreamer(ctx context.Context, t *testing.T, conns itest.PostgresConnStrings) *WalStreamer {
	t.Helper()

	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))
	s, err := NewWalStreamer(ctx, WalStreamerConfig{
		ReplURI:     conns.ReplURI,
		QueryURI:    conns.QueryURI,
		SlotName:    testSlotName,
		Publication: testPubName,
		Tables:      []string{"public.test_wal"},
		Logger:      log,
	})
	if err != nil {
		t.Fatalf("NewWalStreamer: %v", err)
	}

	if err := s.CreatePublication(ctx); err != nil {
		s.Close()
		t.Fatalf("CreatePublication: %v", err)
	}
	if err := s.CreateSlot(ctx); err != nil {
		s.Close()
		t.Fatalf("CreateSlot: %v", err)
	}
	return s
}

// ---------------------------------------------------------------------------
// Connect / Lifecycle
// ---------------------------------------------------------------------------

func TestWalStreamer_ConnectAndIdentify(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	s := newTestStreamer(ctx, t, conns)
	defer s.Close()

	if s.sysID.SystemID == "" {
		t.Error("SystemID must not be empty after IdentifySystem")
	}
}

func TestWalStreamer_SlotLifecycle(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	s := newTestStreamer(ctx, t, conns)
	defer s.Close()

	// Verify the slot exists.
	var exists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
		testSlotName,
	).Scan(&exists); err != nil {
		t.Fatalf("check slot existence: %v", err)
	}
	if !exists {
		t.Fatal("slot should exist after CreateSlot")
	}

	// Drop the slot and verify it is gone.
	if err := s.DropSlot(ctx); err != nil {
		t.Fatalf("DropSlot: %v", err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
		testSlotName,
	).Scan(&exists); err != nil {
		t.Fatalf("check slot after drop: %v", err)
	}
	if exists {
		t.Fatal("slot should not exist after DropSlot")
	}
}

func TestWalStreamer_PublicationLifecycle(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	s := newTestStreamer(ctx, t, conns)
	defer s.Close()

	// Verify the publication exists.
	var exists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`,
		testPubName,
	).Scan(&exists); err != nil {
		t.Fatalf("check publication existence: %v", err)
	}
	if !exists {
		t.Fatal("publication should exist after CreatePublication")
	}

	// Drop and verify.
	if err := s.DropPublication(ctx); err != nil {
		t.Fatalf("DropPublication: %v", err)
	}
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`,
		testPubName,
	).Scan(&exists); err != nil {
		t.Fatalf("check publication after drop: %v", err)
	}
	if exists {
		t.Fatal("publication should not exist after DropPublication")
	}
}

func TestWalStreamer_ReusesExistingSlot(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	s1 := newTestStreamer(ctx, t, conns)
	s1.CreateSlot(ctx) // idempotent: already created in newTestStreamer
	s1.Close()

	// Second streamer with the same slot name — should reuse.
	s2 := newTestStreamer(ctx, t, conns)
	defer s2.Close()

	// The slot must still exist (wasn't dropped on Close) and be reusable,
	// though it only becomes active when Stream() is called.
	var exists bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
		testSlotName,
	).Scan(&exists); err != nil {
		t.Fatalf("check slot exists: %v", err)
	}
	if !exists {
		t.Fatal("slot must still exist after s1.Close() + s2 re-create")
	}
}

// TestWalStreamer_RefusesInvalidatedSlot covers the case max_slot_wal_keep_size
// exists to produce: the server dropped the WAL an idle slot still needed and
// invalidated it. The slot row survives, so an existence check alone reports it
// as reusable. StartReplication would reject it a few steps later anyway, so
// what is asserted here is that the refusal happens at the seam that can name
// the cause — and, more importantly, that CreateSlot never quietly re-creates
// the slot, which is the one recovery move that would skip the gap in silence.
func TestWalStreamer_RefusesInvalidatedSlot(t *testing.T) {
	ctx := context.Background()
	// Retention of zero, so the first checkpoint after the slot goes idle
	// invalidates it. This has to be a startup setting: a command-line setting
	// outranks postgresql.auto.conf, so ALTER SYSTEM + pg_reload_conf would
	// report success and leave the shipped default in force.
	conns := itest.StartPostgresWith(ctx, t, map[string]string{
		"max_slot_wal_keep_size": "0",
	})

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	// Create the slot, then leave it idle — nothing consumes it from here on.
	newTestStreamer(ctx, t, conns).Close()

	// Produce WAL and checkpoint until the server gives up on the slot.
	// Invalidation happens at checkpoint time, not at write time.
	var walStatus string
	for i := 0; i < 30; i++ {
		if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES ($1, 'x', $1)`, i); err != nil {
			t.Fatalf("generate WAL: %v", err)
		}
		if _, err := pool.Exec(ctx, `SELECT pg_switch_wal()`); err != nil {
			t.Fatalf("switch WAL: %v", err)
		}
		if _, err := pool.Exec(ctx, `CHECKPOINT`); err != nil {
			t.Fatalf("checkpoint: %v", err)
		}
		if err := pool.QueryRow(ctx,
			`SELECT coalesce(wal_status, '') FROM pg_replication_slots WHERE slot_name = $1`,
			testSlotName,
		).Scan(&walStatus); err != nil {
			t.Fatalf("read wal_status: %v", err)
		}
		if walStatus == walStatusLost {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Not a Skip: with max_slot_wal_keep_size=0 and a checkpoint per cycle,
	// invalidation is deterministic and arrives within the first few. Skipping
	// instead would let a future breakage of the setup — an image bump where
	// the reload no longer takes, say — turn a real regression into a green
	// run, silently and forever.
	if walStatus != walStatusLost {
		t.Fatalf("slot was not invalidated after 30 switch/checkpoint cycles "+
			"(wal_status=%q); the setup no longer produces the state under test", walStatus)
	}

	// A fresh streamer must not adopt the invalidated slot. newTestStreamer is
	// not usable here — it fails the test on a CreateSlot error, which is the
	// outcome under test.
	s, err := NewWalStreamer(ctx, WalStreamerConfig{
		ReplURI:     conns.ReplURI,
		QueryURI:    conns.QueryURI,
		SlotName:    testSlotName,
		Publication: testPubName,
		Tables:      []string{"public.test_wal"},
		Logger:      slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn})),
	})
	if err != nil {
		t.Fatalf("NewWalStreamer: %v", err)
	}
	defer s.Close()

	err = s.CreateSlot(ctx)
	if err == nil {
		t.Fatal("CreateSlot adopted an invalidated slot; it must refuse so the " +
			"gap is not published as an uninterrupted stream")
	}
	if !strings.Contains(err.Error(), walStatusLost) {
		t.Errorf("error must name the slot's wal_status so an operator can act on it, got: %v", err)
	}
}

// ---------------------------------------------------------------------------
// WAL Streaming — Insert / Update / Delete
// ---------------------------------------------------------------------------

func TestWalStreamer_StreamInsert(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	streamCtx, streamCancel := context.WithCancel(context.Background())
	s := newTestStreamer(streamCtx, t, conns)
	defer s.Close()
	defer streamCancel()

	got := make(chan TxGroup, 1)
	go func() {
		_ = s.Stream(streamCtx, 0, func(txg TxGroup) error {
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()

	awaitStreamLive(ctx, t, pool)

	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (1, 'hello', 42)`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	txg := drainOne(ctx, t, got, "insert")
	if len(txg.Changes) != 1 {
		t.Fatalf("expected 1 change, got %d", len(txg.Changes))
	}
	ch := txg.Changes[0]
	if ch.Type != Insert {
		t.Errorf("Change type = %c, want Insert", ch.Type)
	}
	if ch.Table != "test_wal" {
		t.Errorf("Table = %q, want test_wal", ch.Table)
	}
	if string(ch.Columns["label"]) != "hello" {
		t.Errorf("label = %q, want hello", string(ch.Columns["label"]))
	}
	if string(ch.Columns["value"]) != "42" {
		t.Errorf("value = %q, want 42", string(ch.Columns["value"]))
	}
	if string(ch.Columns["id"]) != "1" {
		t.Errorf("id = %q, want 1", string(ch.Columns["id"]))
	}
}

func TestWalStreamer_StreamUpdate(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	streamCtx, streamCancel := context.WithCancel(context.Background())
	s := newTestStreamer(streamCtx, t, conns)
	defer s.Close()
	defer streamCancel()

	got := make(chan TxGroup, 4)
	go func() {
		_ = s.Stream(streamCtx, 0, func(txg TxGroup) error {
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()

	awaitStreamLive(ctx, t, pool)

	// Insert seed data and drain the insert before testing the update.
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (1, 'hello', 42)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	drainOne(ctx, t, got, "seed insert")

	if _, err := pool.Exec(ctx, `UPDATE test_wal SET value = 99 WHERE id = 1`); err != nil {
		t.Fatalf("update: %v", err)
	}

	txg := drainOne(ctx, t, got, "update")
	if len(txg.Changes) != 1 {
		t.Fatalf("expected 1 change, got %d", len(txg.Changes))
	}
	ch := txg.Changes[0]
	if ch.Type != Update {
		t.Errorf("Change type = %c, want Update", ch.Type)
	}
	if string(ch.Columns["value"]) != "99" {
		t.Errorf("value = %q, want 99", string(ch.Columns["value"]))
	}
	if string(ch.Columns["label"]) != "hello" {
		t.Errorf("label = %q, want hello (unchanged)", string(ch.Columns["label"]))
	}
}

func TestWalStreamer_StreamDeleteWithFullIdentity(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	streamCtx, streamCancel := context.WithCancel(context.Background())
	s := newTestStreamer(streamCtx, t, conns)
	defer s.Close()
	defer streamCancel()

	got := make(chan TxGroup, 4)
	go func() {
		_ = s.Stream(streamCtx, 0, func(txg TxGroup) error {
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()

	awaitStreamLive(ctx, t, pool)

	// Insert seed data and drain before testing the delete.
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (1, 'bye', 77)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	drainOne(ctx, t, got, "seed insert")

	if _, err := pool.Exec(ctx, `DELETE FROM test_wal WHERE id = 1`); err != nil {
		t.Fatalf("delete: %v", err)
	}

	txg := drainOne(ctx, t, got, "delete")
	if len(txg.Changes) != 1 {
		t.Fatalf("expected 1 change, got %d", len(txg.Changes))
	}
	ch := txg.Changes[0]
	if ch.Type != Delete {
		t.Errorf("Change type = %c, want Delete", ch.Type)
	}
	// Under REPLICA IDENTITY FULL the old tuple carries all columns.
	if string(ch.Columns["id"]) != "1" {
		t.Errorf("id = %q, want 1", string(ch.Columns["id"]))
	}
	if string(ch.Columns["label"]) != "bye" {
		t.Errorf("label = %q, want bye", string(ch.Columns["label"]))
	}
	if string(ch.Columns["value"]) != "77" {
		t.Errorf("value = %q, want 77", string(ch.Columns["value"]))
	}
}

// ---------------------------------------------------------------------------
// Reconstruction — start from a past LSN and catch up
// ---------------------------------------------------------------------------

func TestWalStreamer_Reconstruction(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	// Insert data before the streamer is even created.
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (1, 'before', 10)`); err != nil {
		t.Fatalf("insert pre: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (2, 'before', 20)`); err != nil {
		t.Fatalf("insert pre: %v", err)
	}

	// Capture the LSN just after the pre-existing data.
	var startLSN pglogrepl.LSN
	if err := pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()`).Scan(&startLSN); err != nil {
		t.Fatalf("pg_current_wal_lsn: %v", err)
	}

	streamCtx, streamCancel := context.WithCancel(context.Background())
	s := newTestStreamer(streamCtx, t, conns)
	defer s.Close()
	defer streamCancel()

	got := make(chan TxGroup, 4)
	go func() {
		_ = s.Stream(streamCtx, startLSN, func(txg TxGroup) error {
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()

	awaitStreamLive(ctx, t, pool)

	// Insert data after the streamer is live.
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (3, 'after', 30)`); err != nil {
		t.Fatalf("insert post: %v", err)
	}

	// Drain events. We should only see the post-streamer insert, not the two
	// pre-existing rows (they are before startLSN).
	var received int
	for {
		select {
		case txg := <-got:
			received += len(txg.Changes)
			// Keep going — there may be multiple TxGroups for the
			// post-streamer insert (the streamer catches up). In practice there
			// is exactly one TxGroup with one Insert change.
			if received >= 1 {
				goto done
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for post-streamer insert")
		}
	}
done:

	if received != 1 {
		t.Errorf("received %d total changes, expected exactly 1 (the post-streamer insert)", received)
	}
}

// ---------------------------------------------------------------------------
// Checkpoint / Resume — confirm LSN, stop, restart, and verify no-duplicates
// ---------------------------------------------------------------------------

func TestWalStreamer_CheckpointResume(t *testing.T) {
	ctx := context.Background()
	conns := itest.StartPostgres(ctx, t)

	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("connect query pool: %v", err)
	}
	defer pool.Close()

	setupTestTable(ctx, t, pool)
	defer dropTestTable(ctx, pool)

	s := newTestStreamer(ctx, t, conns)
	defer s.Close()

	got := make(chan TxGroup, 4)
	ctxStream, cancelStream := context.WithCancel(ctx)
	go func() {
		_ = s.Stream(ctxStream, 0, func(txg TxGroup) error {
			s.ConfirmLSN(txg.CommitLSN)
			select {
			case got <- txg:
			default:
			}
			return nil
		})
	}()

	awaitStreamLive(ctx, t, pool)

	// Insert first batch.
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (1, 'first', 100)`); err != nil {
		t.Fatalf("insert first: %v", err)
	}

	select {
	case <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for first insert")
	}

	// Stop the first streamer.
	cancelStream()
	s.Close()
	time.Sleep(500 * time.Millisecond) // let WAL processing settle

	// Read the checkpoint LSN by noting the current WAL position.
	var beforeSecondInsert pglogrepl.LSN
	if err := pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()`).Scan(&beforeSecondInsert); err != nil {
		t.Fatalf("pg_current_wal_lsn: %v", err)
	}

	// Insert second batch (while no streamer is active).
	if _, err := pool.Exec(ctx, `INSERT INTO test_wal (id, label, value) VALUES (2, 'second', 200)`); err != nil {
		t.Fatalf("insert second: %v", err)
	}

	// Start a new streamer from the LSN we captured (it will replay the
	// second insert, but should NOT replay the already-confirmed first insert).
	s2 := newTestStreamer(ctx, t, conns)
	defer s2.Close()

	got2 := make(chan TxGroup, 4)
	ctxStream2, cancelStream2 := context.WithCancel(ctx)
	defer cancelStream2()

	go func() {
		_ = s2.Stream(ctxStream2, beforeSecondInsert, func(txg TxGroup) error {
			select {
			case got2 <- txg:
			default:
			}
			return nil
		})
	}()

	awaitStreamLive(ctx, t, pool)

	// Collect all changes received by the second streamer.
	type counted struct {
		changes int
		ids     map[int]bool
	}
	res := counted{ids: make(map[int]bool)}
loop:
	for {
		select {
		case txg := <-got2:
			for _, ch := range txg.Changes {
				if ch.Type == Insert {
					res.changes++
					id := string(ch.Columns["id"])
					switch id {
					case "1":
						res.ids[1] = true
					case "2":
						res.ids[2] = true
					}
				}
			}
			// If we've seen id=2 we can stop — the only post-checkpoint insert.
			if res.ids[2] {
				break loop
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for second insert in resume streamer")
		}
	}

	if res.ids[1] {
		t.Error("resume streamer replayed id=1 which was already confirmed in the first session")
	}
	if !res.ids[2] {
		t.Error("resume streamer did not receive id=2 which was inserted after checkpoint")
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// awaitStreamLive inserts a small marker row and polls the WAL stream (via the
// publication-tables view) to confirm the slot is processing changes. This is a
// loose heuristic; the real synchronization happens via the first actual data
// row, but a brief wait avoids a race between Stream starting and the test
// issuing its first DML.
func awaitStreamLive(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	// A fast way to confirm the slot is active: poll until the slot shows
	// confirmed_flush_lsn > 0 or a small timeout elapses.
	for i := 0; i < 50; i++ {
		var active bool
		if err := pool.QueryRow(ctx,
			`SELECT active FROM pg_replication_slots WHERE slot_name = $1`,
			testSlotName,
		).Scan(&active); err == nil && active {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Last resort: a static wait for the stream goroutine to start.
	time.Sleep(1 * time.Second)
}

// drainOne reads one TxGroup from got, failing the test if it does not arrive
// within 10 seconds.
func drainOne(_ context.Context, t *testing.T, got <-chan TxGroup, label string) TxGroup {
	t.Helper()
	select {
	case txg := <-got:
		return txg
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for WAL %s", label)
		return TxGroup{}
	}
}
