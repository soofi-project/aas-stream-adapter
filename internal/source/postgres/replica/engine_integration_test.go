//go:build integration

package replica

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

// valueDeriver emits one event per updated property row, carrying the value
// before and after the commit as "old->new" in SubmodelID. Resolve reads the
// old value from the replica, Derive the new one: the event is only right if
// Resolve really sees C-1 and Derive really sees C.
type valueDeriver struct{}

type valueDerivation struct {
	ids, old []string
	// marked is set by Derive when a value becomes "two", to carry a
	// RegistrationChanger answer through the outbox.
	marked bool
}

// ChangesRegistrations implements RegistrationChanger.
func (d *valueDerivation) ChangesRegistrations() bool { return d.marked }

func (valueDeriver) Resolve(ctx context.Context, q pgq.Querier, tg cdc.TxGroup) (Derivation, error) {
	d := &valueDerivation{}
	for _, c := range tg.Changes {
		if c.Table != "property_element" || c.Type != cdc.Update {
			continue
		}
		id := string(c.Columns["id"])
		var old *string
		if err := q.QueryRow(ctx, `SELECT value_text FROM property_element WHERE id = $1`, id).Scan(&old); err != nil {
			return nil, err
		}
		d.ids = append(d.ids, id)
		d.old = append(d.old, deref(old))
	}
	return d, nil
}

func (d *valueDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	var out []event.Event
	for i, id := range d.ids {
		var cur *string
		if err := q.QueryRow(ctx, `SELECT value_text FROM property_element WHERE id = $1`, id).Scan(&cur); err != nil {
			return nil, err
		}
		if deref(cur) == "two" {
			d.marked = true
		}
		out = append(out, &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: d.old[i] + "->" + deref(cur)})
	}
	return out, nil
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

type engineRig struct {
	t       *testing.T
	st      itest.BasyxGoStack
	primary *pgxpool.Pool
	replica *pgxpool.Pool
	db      *DB
	slot    string
	pub     string
	// live, when set, is EngineConfig.Live (SOURCE_CONTENT_READ=live).
	live pgq.Querier
	// maxBatch is EngineConfig.MaxBatch.
	maxBatch int
}

// start runs an engine from the replica's current position until the
// returned stop is called or the engine fails; the engine's error is
// delivered on the channel.
func (r *engineRig) start(ctx context.Context, hooks Hooks) (*Engine, func(), <-chan error) {
	r.t.Helper()
	p, err := Prepare(ctx, PrepareConfig{
		PrimaryReplURI: r.st.Primary.ReplURI, Primary: r.primary, Replica: r.replica,
		SlotName: r.slot, Publication: r.pub, SeedWorkers: 2, Logger: testLogger(),
	})
	must(r.t, err)
	streamer, err := cdc.NewWalStreamer(ctx, cdc.WalStreamerConfig{
		ReplURI: r.st.Primary.ReplURI, QueryURI: r.st.Primary.QueryURI,
		SlotName: r.slot, Publication: r.pub, Logger: testLogger(),
	})
	must(r.t, err)
	e := NewEngine(EngineConfig{
		Streamer: streamer, DB: r.db, StartLSN: p.StartLSN,
		Streams: []Stream{{Name: "values", Deriver: valueDeriver{}}},
		Logger:  testLogger(), Hooks: hooks, Live: r.live, MaxBatch: r.maxBatch,
	})
	ectx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- e.Run(ectx) }()
	stopped := make(chan error, 1)
	stop := func() {
		cancel()
		streamer.Close()
	}
	go func() { stopped <- <-done }()
	return e, stop, stopped
}

func (r *engineRig) outboxValues(ctx context.Context) []string {
	r.t.Helper()
	rows, err := r.replica.Query(ctx, `SELECT payload FROM `+outboxTable+` WHERE stream = 'values' ORDER BY lsn, seq`)
	must(r.t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var b []byte
		must(r.t, rows.Scan(&b))
		ev, err := event.Decode(b)
		must(r.t, err)
		out = append(out, ev.(*event.SubmodelEvent).SubmodelID)
	}
	return out
}

func TestEngineDerivesFromBothStatesAndSurvivesCrashes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	primary, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	replicaPool, err := OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(replicaPool.Close)
	db := NewDB(replicaPool)
	t.Cleanup(func() { _ = db.Close() })
	r := &engineRig{t: t, st: st, primary: primary, replica: replicaPool, db: db, slot: "itest_engine", pub: "itest_engine_pub"}

	const sm = "urn:itest:engine:sm"
	must(t, st.API.CreateSubmodel(itest.GoSubmodelWithCollection(sm, "Coll", "a1")))

	// 1. Both states, drain, confirm.
	e, stop, stopped := r.start(ctx, Hooks{})
	must(t, st.API.PatchValue(sm, "Coll.a1", "one"))
	must(t, st.API.PatchValue(sm, "Coll.a1", "two"))

	src := NewStreamSource(e, replicaPool, "values", nil, testLogger())
	sctx, scancel := context.WithCancel(ctx)
	items, err := src.Start(sctx, nil)
	must(t, err)
	var got []mirror.StreamItem
	for len(got) < 2 {
		select {
		case it := <-items:
			got = append(got, it)
		case <-time.After(30 * time.Second):
			t.Fatalf("drain delivered %d of 2 items", len(got))
		}
	}
	if a, b := got[0].Event.(*event.SubmodelEvent).SubmodelID, got[1].Event.(*event.SubmodelEvent).SubmodelID; a != "v-a1->one" || b != "one->two" {
		t.Fatalf("events %q, %q; want v-a1->one, one->two (old from C-1, new from C)", a, b)
	}
	if got[0].CommitID == "" || got[0].CommitID == got[1].CommitID {
		t.Fatalf("commit ids %q %q", got[0].CommitID, got[1].CommitID)
	}
	// The derivation's RegistrationChanger answer survives the outbox (#248).
	if got[0].ChangesRegistrations || !got[1].ChangesRegistrations {
		t.Fatalf("ChangesRegistrations %v, %v; want false, true", got[0].ChangesRegistrations, got[1].ChangesRegistrations)
	}
	src.ConfirmCheckpoint(got[0].Checkpoint)
	// The delete runs behind the confirm.
	itest.Eventually(t, 10*time.Second, func() error {
		if v := r.outboxValues(ctx); len(v) != 1 || v[0] != "one->two" {
			return fmt.Errorf("after confirming the first row the outbox holds %v", v)
		}
		return nil
	})
	scancel()

	// Crash during the drain, before the ack: the second row was delivered
	// but never confirmed, so the restarted drain resumes behind the first
	// row's checkpoint and delivers it again — a duplicate, no loss.
	dctx, dcancel := context.WithCancel(ctx)
	items2, err := NewStreamSource(e, replicaPool, "values", nil, testLogger()).Start(dctx, got[0].Checkpoint)
	must(t, err)
	select {
	case it := <-items2:
		if it.Event.(*event.SubmodelEvent).SubmodelID != "one->two" {
			t.Fatalf("resumed drain delivered %v", it.Event)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("resumed drain delivered nothing")
	}
	dcancel()

	// Crash after the ack, before the delete: the store holds the second
	// row's checkpoint, the row is still in the outbox. The restart deletes
	// it and delivers nothing more.
	if v := r.outboxValues(ctx); len(v) != 1 {
		t.Fatalf("before the restart the outbox holds %v, want the unconfirmed row", v)
	}
	items3, err := NewStreamSource(e, replicaPool, "values", nil, testLogger()).Start(ctx, got[1].Checkpoint)
	must(t, err)
	if v := r.outboxValues(ctx); len(v) != 0 {
		t.Fatalf("a drain resumed behind every row left %v in the outbox", v)
	}
	select {
	case it := <-items3:
		t.Fatalf("a drain resumed behind every row delivered %v", it.Event)
	case <-time.After(2 * time.Second):
	}
	stop()
	<-stopped

	// 2. Crash inside the transaction (between apply and outbox): rolled back,
	// slot not confirmed, redelivered and applied fresh — exactly once.
	var fail atomic.Bool
	fail.Store(true)
	_, stop, stopped = r.start(ctx, Hooks{AfterApply: func(pglogrepl.LSN) error {
		if fail.Load() {
			return ErrHook
		}
		return nil
	}})
	must(t, st.API.PatchValue(sm, "Coll.a1", "three"))
	select {
	case err := <-stopped:
		if !errors.Is(err, ErrHook) {
			t.Fatalf("engine stopped with %v, want the injected failure", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("engine did not stop on the injected failure")
	}
	stop()
	fail.Store(false)
	_, stop, stopped = r.start(ctx, Hooks{})
	itest.Eventually(t, 30*time.Second, func() error {
		v := r.outboxValues(ctx)
		if fmt.Sprint(v) != "[two->three]" {
			return fmt.Errorf("outbox %v, want [two->three]", v)
		}
		return nil
	})
	stop()
	<-stopped

	// 3. Crash after the replica commit, before the slot confirm: the commit
	// is redelivered and the LSN guard skips it — no duplicate row.
	fail.Store(true)
	_, stop, stopped = r.start(ctx, Hooks{AfterCommit: func(pglogrepl.LSN) error {
		if fail.Load() {
			return ErrHook
		}
		return nil
	}})
	must(t, st.API.PatchValue(sm, "Coll.a1", "four"))
	select {
	case err := <-stopped:
		if !errors.Is(err, ErrHook) {
			t.Fatalf("engine stopped with %v, want the injected failure", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("engine did not stop on the injected failure")
	}
	stop()
	fail.Store(false)
	_, stop, stopped = r.start(ctx, Hooks{})
	must(t, st.API.PatchValue(sm, "Coll.a1", "five"))
	itest.Eventually(t, 30*time.Second, func() error {
		v := r.outboxValues(ctx)
		want := []string{"two->three", "three->four", "four->five"}
		if fmt.Sprint(v) != fmt.Sprint(want) {
			return fmt.Errorf("outbox %v, want %v", v, want)
		}
		return nil
	})
	stop()
	<-stopped

	// A stored checkpoint ahead of the replica is from before a re-seed: it
	// is ignored, so nothing below it is deleted or skipped.
	items4, err := NewStreamSource(e, replicaPool, "values", nil, testLogger()).Start(ctx, EncodeCheckpoint(0xFFFF_0000_0000_0000, 0, 0))
	must(t, err)
	select {
	case it := <-items4:
		if it.Event.(*event.SubmodelEvent).SubmodelID != "two->three" {
			t.Fatalf("a drain behind a stale checkpoint started at %v", it.Event)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a stale checkpoint made the drain skip the remaining rows")
	}

	// A checkpoint of another seed generation, even one below the replica's
	// position, is ignored too: its positions say nothing about this outbox.
	items5, err := NewStreamSource(e, replicaPool, "values", nil, testLogger()).Start(ctx, EncodeCheckpoint(e.Applied(), 0, 0x1))
	must(t, err)
	select {
	case it := <-items5:
		if it.Event.(*event.SubmodelEvent).SubmodelID != "two->three" {
			t.Fatalf("a drain behind a checkpoint of another seed started at %v", it.Event)
		}
		if g, ok := checkpointGeneration(it.Checkpoint); !ok || g == 0x1 || g == 0 {
			t.Fatalf("delivered checkpoint carries generation %s, %v; want the replica's", g, ok)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("a checkpoint of another seed made the drain skip the remaining rows")
	}
}

// TestEngineDerivesNothingForUnchangedContent: a PATCH that writes the value
// an element already holds produces no event (#239); a real change still
// does, judged against the state its own predecessor left — also when both
// sit in one replica transaction — and in SOURCE_CONTENT_READ=live mode,
// whose reads see the primary.
func TestEngineDerivesNothingForUnchangedContent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	primary, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	replicaPool, err := OpenPool(ctx, st.ReplicaURI)
	must(t, err)
	t.Cleanup(replicaPool.Close)
	db := NewDB(replicaPool)
	t.Cleanup(func() { _ = db.Close() })
	r := &engineRig{t: t, st: st, primary: primary, replica: replicaPool, db: db, slot: "itest_unchanged", pub: "itest_unchanged_pub"}

	const sm = "urn:itest:unchanged:sm"
	must(t, st.API.CreateSubmodel(itest.GoSubmodelWithCollection(sm, "Coll", "a1")))

	waitFor := func(want []string) {
		t.Helper()
		itest.Eventually(t, 60*time.Second, func() error {
			if got := r.outboxValues(ctx); fmt.Sprint(got) != fmt.Sprint(want) {
				return fmt.Errorf("outbox holds %v, want %v", got, want)
			}
			return nil
		})
	}

	// 1. One commit per transaction: x, x again, y, y again, then z as a
	// marker that everything before it was processed.
	r.maxBatch = 1
	e, stop, stopped := r.start(ctx, Hooks{})
	for _, v := range []string{"x", "x", "y", "y", "z"} {
		must(t, st.API.PatchValue(sm, "Coll.a1", v))
	}
	want := []string{"v-a1->x", "x->y", "y->z"}
	waitFor(want)
	applied := e.Applied()
	stop()
	<-stopped

	// 2. One batch: the commits queue up while the engine is down and are
	// taken into one replica transaction, where each is judged against the
	// state the previous one left.
	for _, v := range []string{"z", "q", "q", "z"} {
		must(t, st.API.PatchValue(sm, "Coll.a1", v))
	}
	r.maxBatch = 0
	e, stop, stopped = r.start(ctx, Hooks{})
	want = append(want, "z->q", "q->z")
	waitFor(want)
	if e.LargestBatch() < 2 {
		t.Logf("the commits were not batched (largest batch %d); the in-batch case was not exercised", e.LargestBatch())
	}
	if e.Applied() <= applied {
		t.Fatalf("the replica did not advance past the unchanged commits")
	}
	stop()
	<-stopped

	// 3. Live mode reads the primary, where the commit is already visible.
	// The comparison must still use the replica, or every update would look
	// unchanged and nothing would be emitted.
	r.live = primary
	_, stop, stopped = r.start(ctx, Hooks{})
	must(t, st.API.PatchValue(sm, "Coll.a1", "z"))
	must(t, st.API.PatchValue(sm, "Coll.a1", "w"))
	want = append(want, "w->w") // live: Resolve's "old" is read from the primary too
	waitFor(want)
	stop()
	<-stopped
}
