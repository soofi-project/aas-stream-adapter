//go:build integration

package submodel

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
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

// TestPostgresSubmodel_WithoutIndexBacklogIsAddressedAsOfNow is the same story
// with the index switched off, and it asserts the opposite outcome on purpose.
//
// Without the counter-test the switch is untested in the only direction that
// matters: a DisableIndex that quietly kept using the index would make the
// degraded arm of the write-path evaluation measure the correct configuration
// twice and report the defect as absent. So tx A — committed before the rename
// — must here arrive under the *new* path, which is precisely the
// misaddressing the index exists to prevent.
func TestPostgresSubmodel_WithoutIndexBacklogIsAddressedAsOfNow(t *testing.T) {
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
		SlotName:        "no_index_itest_slot",
		PublicationName: "no_index_itest_pub",
		IndexDir:        t.TempDir(),
		DisableIndex:    true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { a.Close() })

	if a.index != nil {
		t.Fatal("DisableIndex left an index open — the degraded arm would measure the correct configuration")
	}

	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 99 WHERE id = 5`); err != nil {
		t.Fatalf("tx A: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE submodel_element SET idshort_path = 'Renamed', id_short = 'Renamed' WHERE id = 5`); err != nil {
		t.Fatalf("tx B: %v", err)
	}

	ch, err := a.Start(ctx, mirror.Checkpoint(nil))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	first := awaitNonCheckpointItem(t, ch, 60*time.Second)
	se, ok := first.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("first event is %T, want *event.SubmodelEvent", first.Event)
	}
	if se.ElementIDShortPath != "Renamed" {
		t.Errorf("tx A addressed as %q, want %q — without the index the live query answers as of now",
			se.ElementIDShortPath, "Renamed")
	}

	if n := a.IndexMisses(); n == 0 {
		t.Error("IndexMisses = 0, want > 0 — every lookup should have fallen back to a live query")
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

// --- crash between a published event and its durable checkpoint ---

var errCrashStore = errors.New("checkpoint store failed")

// crashPublisher accepts everything and remembers the idShort paths it saw, so
// the checkpoint store below can be made to fail at a chosen event rather than
// at a call count — the WAL of a real database carries transactions the test
// did not write, and counting them is a race.
type crashPublisher struct {
	mu    sync.Mutex
	paths []string
}

func (p *crashPublisher) Name() string { return "crash-itest" }

func (p *crashPublisher) Publish(_ context.Context, e event.Event, _ string) error {
	se, ok := e.(*event.SubmodelEvent)
	if !ok {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.paths = append(p.paths, se.ElementIDShortPath)
	return nil
}

func (p *crashPublisher) Close() error { return nil }

func (p *crashPublisher) saw(path string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, got := range p.paths {
		if got == path {
			return true
		}
	}
	return false
}

// crashCheckpointStore is an in-memory CheckpointStore whose first Store call
// after failWhen turns true fails without persisting — the process dying
// between a successful publish and its durable checkpoint.
type crashCheckpointStore struct {
	current  mirror.Checkpoint
	failWhen func() bool
	failed   bool
}

func (s *crashCheckpointStore) Load(context.Context) (mirror.Checkpoint, error) {
	return s.current, nil
}

func (s *crashCheckpointStore) Store(_ context.Context, cp mirror.Checkpoint) error {
	if !s.failed && s.failWhen != nil && s.failWhen() {
		s.failed = true
		return errCrashStore
	}
	s.current = cp
	return nil
}

func (s *crashCheckpointStore) Close() error { return nil }

// The invariant, against a real database and the real pipeline: the identity
// index must never be further along than the checkpoint a restart resumes from.
//
// The pipeline publishes, then stores the checkpoint. Maintaining the index
// right after emitting a transaction's events put it ahead of that store, so a
// crash in the gap left the index holding a transaction the broker had never
// acknowledged — and the restart replayed exactly that transaction against an
// index that already contained it.
//
// The rename below is published successfully and its checkpoint store then
// fails. Afterwards the index position must still be the last checkpoint that
// did become durable, and the restart must resume rather than re-seed or warn
// about starting behind the index.
func TestPostgresSubmodel_IndexNeverRunsAheadOfTheCheckpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	setupMonitoredSchema(ctx, t, pool)

	cfg := Config{
		ReplURI:         conns.ReplURI,
		QueryURI:        conns.QueryURI,
		SlotName:        "identity_crash_itest_slot",
		PublicationName: "identity_crash_itest_pub",
		IndexDir:        t.TempDir(),
	}

	a, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// tx 1: a value-only PATCH, published and checkpointed normally.
	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 99 WHERE id = 5`); err != nil {
		t.Fatalf("tx 1: %v", err)
	}
	// tx 2: the rename. Its event is published; its checkpoint is not.
	if _, err := pool.Exec(ctx,
		`UPDATE submodel_element SET idshort_path = 'Renamed', id_short = 'Renamed' WHERE id = 5`); err != nil {
		t.Fatalf("tx 2: %v", err)
	}

	pub := &crashPublisher{}
	store := &crashCheckpointStore{failWhen: func() bool { return pub.saw("Renamed") }}

	runCtx, runCancel := context.WithTimeout(ctx, 90*time.Second)
	runErr := mirror.Run(runCtx, a, mirror.PassthroughRouter{}, pub, store, nil)
	runCancel()
	if !errors.Is(runErr, errCrashStore) {
		t.Fatalf("Run error = %v, want the failed checkpoint store", runErr)
	}
	if !pub.saw("BatteryLevel") {
		t.Errorf("published paths = %v, want the pre-rename event among them", pub.paths)
	}

	pos, found, err := a.index.Position()
	if err != nil || !found {
		t.Fatalf("index position = (%d, %v, %v)", pos, found, err)
	}
	checkpointLSN := cdc.LSNFromCheckpoint(store.current)
	if pos != uint64(checkpointLSN) {
		t.Errorf("index position = %d, durable checkpoint = %d — the index must be level with the checkpoint, never ahead of it",
			pos, checkpointLSN)
	}
	if n := a.IndexMisses(); n != 0 {
		t.Errorf("IndexMisses = %d, want 0", n)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// The restart. Same directory and slot, so the second New finds the file
	// its predecessor left — and, because the index is level with the
	// checkpoint, neither recovery path fires.
	var logged bytes.Buffer
	cfg.Logger = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo}))
	b, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("second New: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	ch, err := b.Start(ctx, store.current)
	if err != nil {
		t.Fatalf("second Start: %v", err)
	}
	for _, unwanted := range []string{
		"needs a full scan",
		"re-seeding from a full scan",
		"resuming behind the identity index",
	} {
		if bytes.Contains(logged.Bytes(), []byte(unwanted)) {
			t.Errorf("restart logged %q; want a plain resume:\n%s", unwanted, logged.String())
		}
	}

	// THE ASSERTION. Postgres resumes from the checkpointed position inclusive,
	// so the first thing replayed is tx 1 — the value-only PATCH, whose address
	// exists nowhere but the index. It must still be BatteryLevel: tx 1 reports
	// a change made before the rename, and the rename's index update is one the
	// broker never acknowledged. Maintaining the index right after emitting
	// would have written it anyway, and this event would come back addressed as
	// Renamed.
	replayed := awaitNonCheckpointItem(t, ch, 60*time.Second)
	first, ok := replayed.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("replayed event is %T, want *event.SubmodelEvent", replayed.Event)
	}
	if first.ElementIDShortPath != "BatteryLevel" {
		t.Errorf("replayed tx 1 addressed as %q, want %q — the unconfirmed rename must not have reached the index",
			first.ElementIDShortPath, "BatteryLevel")
	}

	// Then the rename itself, and a fresh PATCH resolved from the resumed index.
	renamed := awaitNonCheckpointItem(t, ch, 60*time.Second)
	if se, ok := renamed.Event.(*event.SubmodelEvent); !ok || se.ElementIDShortPath != "Renamed" {
		t.Fatalf("replayed rename = %+v, want it addressed as Renamed", renamed.Event)
	}
	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_num = 100 WHERE id = 5`); err != nil {
		t.Fatalf("tx 3: %v", err)
	}
	after := awaitNonCheckpointItem(t, ch, 60*time.Second)
	se, ok := after.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("post-restart event is %T, want *event.SubmodelEvent", after.Event)
	}
	if se.ElementIDShortPath != "Renamed" {
		t.Errorf("post-restart event addressed as %q, want %q from the resumed index", se.ElementIDShortPath, "Renamed")
	}
	if n := b.IndexMisses(); n != 0 {
		t.Errorf("IndexMisses after restart = %d, want 0 — nothing should have needed a live query", n)
	}
}
