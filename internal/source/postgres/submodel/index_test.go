package submodel

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// THE POINT OF THE INDEX, in one test.
//
// Two ordinary transactions, in order:
//
//	tx A: UPDATE property_element SET value_num = … WHERE id = 42
//	tx B: UPDATE submodel_element SET idshort_path = 'renamed' WHERE id = 42
//
// The adapter reads the WAL behind the writer, so by the time it processes tx A
// the database already holds tx B's state — the read-back returns the *new*
// idShort, and a live query would return the new path. tx A's event must
// nonetheless be addressed as of tx A, because that is the change it reports.
//
// The index delivers that by construction rather than by special case: while A
// is being processed, B has simply not been applied to it yet.
func TestHandleTransaction_RenameAfterCommitDoesNotReaddressEarlierEvent(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	putElement(t, a, 42, 100, 42, "temperature")

	// The live database is already renamed — this is the read-back the adapter
	// would fall back to, and it is exactly what must NOT reach the event.
	renamed := "renamed"
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(&renamed)
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return prop, nil
	}

	ch := make(chan mirror.StreamItem, 4)
	lastSent := pglogrepl.LSN(50)

	txA := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(100),
		Changes: []cdc.Change{
			change("property_element", cdc.Update, map[string]string{"id": "42", "value_num": "23"}),
		},
	}
	if err := a.handleTransaction(context.Background(), txA, ch, &lastSent); err != nil {
		t.Fatalf("handleTransaction(tx A): %v", err)
	}

	txB := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(200),
		Changes: []cdc.Change{
			change("submodel_element", cdc.Update, map[string]string{
				"id": "42", "submodel_id": "100", "root_sme_id": "42", "idshort_path": "renamed",
			}),
		},
	}
	if err := a.handleTransaction(context.Background(), txB, ch, &lastSent); err != nil {
		t.Fatalf("handleTransaction(tx B): %v", err)
	}
	close(ch)

	var paths []string
	for item := range ch {
		se, ok := item.Event.(*event.SubmodelEvent)
		if !ok {
			t.Fatalf("item event is %T, want *event.SubmodelEvent", item.Event)
		}
		paths = append(paths, se.ElementIDShortPath)
	}
	if len(paths) != 2 {
		t.Fatalf("got %d events, want 2", len(paths))
	}
	if paths[0] != "temperature" {
		t.Errorf("tx A addressed as %q, want %q — the value change happened before the rename", paths[0], "temperature")
	}
	if paths[1] != "renamed" {
		t.Errorf("tx B addressed as %q, want %q", paths[1], "renamed")
	}
	if n := a.IndexMisses(); n != 0 {
		t.Errorf("IndexMisses = %d, want 0", n)
	}

	// tx B is staged once its own event is out, so anything after it is
	// addressed with the new path...
	if path := a.indexElementPath("42"); path != "renamed" {
		t.Errorf("index path after tx B = %q, want %q", path, "renamed")
	}
	// ...while the store still holds the old one, because tx B's checkpoint has
	// not been confirmed durable. That is the whole point of the staging: on
	// disk the index never runs ahead of the position a restart resumes from.
	if path, found, err := a.index.ElementPath(42); err != nil || !found || path != "temperature" {
		t.Errorf("stored path after tx B = (%q, %v, %v), want (\"temperature\", true, nil) — tx B is unconfirmed", path, found, err)
	}
}

// The crash the staging closes.
//
// The transaction a restart replays first is precisely the one whose events
// were emitted but whose checkpoint never became durable. Writing the index
// right after emitting would leave that transaction already applied to it, so
// the replay resolves against a state that includes the very change it is
// reporting.
//
// The backlog delete has exactly that shape — it both reads the index and
// removes what it read. submodel_identifier is absent from the tuple (WAL
// written before REPLICA IDENTITY FULL took effect), so the event's identifier
// can only come from the index, and the same transaction deletes that entry.
func TestHandleTransaction_CrashBeforeConfirmReplaysAgainstThePreTransactionIndex(t *testing.T) {
	index := newTestIndex(t)
	txDelete := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(200),
		Tables:    map[string]bool{"submodel": true},
		Changes: []cdc.Change{
			change("submodel", cdc.Delete, map[string]string{"id": "42"}),
		},
	}

	a := newTestAdapterWithIndex(t, index)
	a.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := a.applyIndexNow(cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(100),
		Changes: []cdc.Change{
			change("submodel", cdc.Insert, map[string]string{
				"id": "42", "submodel_identifier": "https://example.com/sm/1",
			}),
		},
	}); err != nil {
		t.Fatalf("applyIndexNow: %v", err)
	}

	ch := make(chan mirror.StreamItem, 4)
	lastSent := pglogrepl.LSN(100)
	if err := a.handleTransaction(context.Background(), txDelete, ch, &lastSent); err != nil {
		t.Fatalf("handleTransaction: %v", err)
	}
	if got := submodelIDOf(t, <-ch); got != "https://example.com/sm/1" {
		t.Fatalf("first pass resolved %q, want the identifier from the index", got)
	}

	// The process dies here: the checkpoint never reached the broker, so
	// ConfirmCheckpoint was never called. The store must still be at the
	// previous transaction, and the staged delete must be gone with the
	// process — a restart is a fresh Adapter over the same store.
	if pos, found, _ := index.Position(); !found || pos != 100 {
		t.Errorf("index position = %d after the crash, want 100 — the delete must not have been written", pos)
	}
	restarted := newTestAdapterWithIndex(t, index)
	restarted.log = slog.New(slog.NewTextHandler(io.Discard, nil))

	ch2 := make(chan mirror.StreamItem, 4)
	lastSent2 := pglogrepl.LSN(100)
	if err := restarted.handleTransaction(context.Background(), txDelete, ch2, &lastSent2); err != nil {
		t.Fatalf("handleTransaction after restart: %v", err)
	}
	if got := submodelIDOf(t, <-ch2); got != "https://example.com/sm/1" {
		t.Errorf("replayed delete resolved %q, want the identifier as of before the transaction", got)
	}
}

func submodelIDOf(t *testing.T, item mirror.StreamItem) string {
	t.Helper()
	se, ok := item.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("item event is %T, want *event.SubmodelEvent", item.Event)
	}
	return se.Submodel.ID()
}

// Index maintenance must run for transactions that touch the `submodel` table
// too. handleTransaction branches away to handleElementChanges as soon as the
// transaction leaves that table alone, so a maintenance hook placed in element
// resolution would miss exactly the inserts and deletes that fill the submodel
// bucket.
func TestIndexMaintenance_MaintainsSubmodelBucket(t *testing.T) {
	a := newTestAdapter(t)

	apply := func(c cdc.Change, lsn pglogrepl.LSN) {
		t.Helper()
		if err := a.applyIndexNow(cdc.TxGroup{CommitLSN: lsn, Changes: []cdc.Change{c}}); err != nil {
			t.Fatalf("applyIndexNow: %v", err)
		}
	}

	apply(change("submodel", cdc.Insert, map[string]string{
		"id": "100", "submodel_identifier": "https://example.com/sm/1",
	}), 100)
	if got, found, _ := a.index.SubmodelIdentifier(100); !found || got != "https://example.com/sm/1" {
		t.Fatalf("after insert: (%q, %v), want the identifier", got, found)
	}

	apply(change("submodel", cdc.Update, map[string]string{
		"id": "100", "submodel_identifier": "https://example.com/sm/renamed",
	}), 200)
	if got, _, _ := a.index.SubmodelIdentifier(100); got != "https://example.com/sm/renamed" {
		t.Errorf("after update: %q, want the new identifier", got)
	}

	apply(change("submodel", cdc.Delete, map[string]string{
		"id": "100", "submodel_identifier": "https://example.com/sm/renamed",
	}), 300)
	if _, found, _ := a.index.SubmodelIdentifier(100); found {
		t.Error("after delete: entry still present")
	}
}

func TestIndexMaintenance_MaintainsElementBuckets(t *testing.T) {
	a := newTestAdapter(t)

	apply := func(cs []cdc.Change, lsn pglogrepl.LSN) {
		t.Helper()
		if err := a.applyIndexNow(cdc.TxGroup{CommitLSN: lsn, Changes: cs}); err != nil {
			t.Fatalf("applyIndexNow: %v", err)
		}
	}

	// A collection root and one child, as BaSyx Go writes them in one commit.
	apply([]cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "coll",
		}),
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "2", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "coll.a",
		}),
	}, 100)

	for _, tc := range []struct{ id, submodel, root int64 }{{1, 100, 1}, {2, 100, 1}} {
		elem, found, err := a.index.Element(tc.id)
		if err != nil || !found {
			t.Fatalf("element %d: (%v, %v)", tc.id, found, err)
		}
		if elem.SubmodelSurrogate != tc.submodel || elem.RootID != tc.root {
			t.Errorf("element %d = %+v, want submodel %d root %d", tc.id, elem, tc.submodel, tc.root)
		}
	}
	if path, found, _ := a.index.ElementPath(1); !found || path != "coll" {
		t.Errorf("root path = (%q, %v), want (\"coll\", true)", path, found)
	}
	// Paths are stored for roots only: the adapter rebuilds the root, so a
	// child's path is never the one an event carries.
	if _, found, _ := a.index.ElementPath(2); found {
		t.Error("a child's path was stored; only roots carry one")
	}

	// A NULL root_sme_id (absent column) means the element is its own root.
	apply([]cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "3", "submodel_id": "100", "idshort_path": "solo",
		}),
	}, 200)
	if elem, _, _ := a.index.Element(3); elem.RootID != 3 {
		t.Errorf("element 3 root = %d, want its own id 3", elem.RootID)
	}
	if path, found, _ := a.index.ElementPath(3); !found || path != "solo" {
		t.Errorf("own-root path = (%q, %v), want (\"solo\", true)", path, found)
	}

	// A rename rewrites the path in place.
	apply([]cdc.Change{
		change("submodel_element", cdc.Update, map[string]string{
			"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "renamed",
		}),
	}, 300)
	if path, _, _ := a.index.ElementPath(1); path != "renamed" {
		t.Errorf("path after rename = %q, want %q", path, "renamed")
	}

	// A delete removes both the owner entry and the path.
	apply([]cdc.Change{
		change("submodel_element", cdc.Delete, map[string]string{
			"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "renamed",
		}),
	}, 400)
	if _, found, _ := a.index.Element(1); found {
		t.Error("deleted element still in the index")
	}
	if _, found, _ := a.index.ElementPath(1); found {
		t.Error("deleted element's path still in the index")
	}
}

// The position moves with the entries, in the same store transaction, and only
// once the transaction's event checkpoint is durable.
//
// Both halves are load-bearing. Without the position a restart could not tell
// how far the index had been maintained. Without the wait the index would sit
// one transaction ahead of the resume point, and a crash in that gap would let
// the replayed transaction resolve against an index that already holds it.
func TestStageIndex_PositionAdvancesOnlyOnConfirm(t *testing.T) {
	a := newTestAdapter(t)
	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(4242),
		Changes: []cdc.Change{
			change("submodel", cdc.Insert, map[string]string{
				"id": "100", "submodel_identifier": "https://example.com/sm/1",
			}),
		},
	}
	if err := a.stageIndex(tg); err != nil {
		t.Fatalf("stageIndex: %v", err)
	}

	// Staged, so the entry answers lookups...
	if got, ok := a.indexSubmodelIdentifier("100"); !ok || got != "https://example.com/sm/1" {
		t.Errorf("staged lookup = (%q, %v), want the identifier", got, ok)
	}
	// ...but nothing is on disk, and the position has not moved.
	if _, found, _ := a.index.SubmodelIdentifier(100); found {
		t.Error("the staged entry reached the store before its checkpoint was confirmed")
	}
	if pos, found, _ := a.index.Position(); found {
		t.Errorf("position = %d before confirmation, want none", pos)
	}

	if err := a.flushIndex(pglogrepl.LSN(4242)); err != nil {
		t.Fatalf("flushIndex: %v", err)
	}
	if got, found, _ := a.index.SubmodelIdentifier(100); !found || got != "https://example.com/sm/1" {
		t.Errorf("after confirmation: (%q, %v), want the identifier on disk", got, found)
	}
	pos, found, err := a.index.Position()
	if err != nil || !found {
		t.Fatalf("Position() = (%d, %v, %v)", pos, found, err)
	}
	if pos != 4242 {
		t.Errorf("position = %d, want the commit LSN 4242", pos)
	}
}

// A confirmation that names a checkpoint older than the staged commit — the
// non-final item of a multi-event commit carries the previous one — flushes
// nothing. Writing the transaction anyway would put the index ahead of the
// resume point, which is the whole thing this avoids.
func TestFlushIndex_LeavesTransactionsPastTheCheckpointStaged(t *testing.T) {
	a := newTestAdapter(t)
	if err := a.stageIndex(cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(200),
		Changes: []cdc.Change{
			change("submodel", cdc.Insert, map[string]string{
				"id": "100", "submodel_identifier": "https://example.com/sm/1",
			}),
		},
	}); err != nil {
		t.Fatalf("stageIndex: %v", err)
	}
	if err := a.flushIndex(pglogrepl.LSN(100)); err != nil {
		t.Fatalf("flushIndex: %v", err)
	}
	if _, found, _ := a.index.SubmodelIdentifier(100); found {
		t.Error("a transaction past the confirmed checkpoint was written to the store")
	}
	if pos, found, _ := a.index.Position(); found {
		t.Errorf("position = %d, want none — nothing was flushed", pos)
	}
}

// A transaction touching neither table still advances the position, so an idle
// stream does not leave the index looking arbitrarily far behind.
func TestIndexMaintenance_AdvancesPositionForUnrelatedTransaction(t *testing.T) {
	a := newTestAdapter(t)
	if err := a.applyIndexNow(cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(7),
		Changes: []cdc.Change{
			change("property_element", cdc.Update, map[string]string{"id": "42"}),
		},
	}); err != nil {
		t.Fatalf("applyIndexNow: %v", err)
	}
	if pos, _, _ := a.index.Position(); pos != 7 {
		t.Errorf("position = %d, want 7", pos)
	}
}

// Resuming behind the index is the one case a seed anchor cannot cover: the
// event checkpoint lives in the broker and can be older than the anchor. It is
// reported at startup rather than left to be noticed in the events.
func TestStart_WarnsWhenResumingBehindTheIndex(t *testing.T) {
	var logged bytes.Buffer
	a := newTestAdapter(t)
	a.log = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	if err := a.applyIndexNow(cdc.TxGroup{CommitLSN: pglogrepl.LSN(1000)}); err != nil {
		t.Fatalf("applyIndexNow: %v", err)
	}

	a.warnIfStartingBehindIndex(pglogrepl.LSN(400))
	if !bytes.Contains(logged.Bytes(), []byte("resuming behind the identity index")) {
		t.Errorf("no warning for a start position behind the index; got: %s", logged.String())
	}

	logged.Reset()
	a.warnIfStartingBehindIndex(pglogrepl.LSN(1000))
	if logged.Len() != 0 {
		t.Errorf("warned for a start position level with the index: %s", logged.String())
	}
}

// The other direction of warnIfStartingBehindIndex — the broker checkpoint AHEAD
// of the index — is not a harmless lag but the crash window the recovery exists
// for: the broker durably stored a transaction's checkpoint whose index write
// never landed, and the index would quietly miss that identity update forever.
// reconcileIndex must detect it and fail loudly rather than stream on.
//
// The unit adapter has no query pool, so the re-seed itself fails — which is
// the point: a start in this state is a startup error, not a resumed stream.
func TestStart_IndexBehindCheckpointFailsLoudly(t *testing.T) {
	var logged bytes.Buffer
	a := newTestAdapter(t)
	a.log = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	if err := a.applyIndexNow(cdc.TxGroup{CommitLSN: pglogrepl.LSN(1000)}); err != nil {
		t.Fatalf("applyIndexNow: %v", err)
	}

	err := a.reconcileIndex(context.Background(), pglogrepl.LSN(2000))
	if err == nil {
		t.Fatal("reconcileIndex with a checkpoint ahead of the index succeeded; want an error")
	}
	if !bytes.Contains(logged.Bytes(), []byte("identity index is behind the broker checkpoint")) {
		t.Errorf("no warning for a checkpoint ahead of the index; got: %s", logged.String())
	}
	if a.index != nil {
		t.Error("index not released after a failed re-seed")
	}
}

// The index directory is required rather than defaulted here: the default
// belongs to configuration loading, and silently picking one would let a
// mis-wired composition root write the index somewhere nobody mounted.
func TestOpenIndex_RequiresADirectory(t *testing.T) {
	_, err := openIndex(context.Background(), nil, "  ", "slot", slog.Default())
	if err == nil {
		t.Fatal("want an error for an empty index directory, got nil")
	}
}
