package submodel

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/identity"
)

// newTestAdapter builds an Adapter with a real, empty identity index and with
// live-query seams that fail the test when hit — tests that expect a query
// override them explicitly, everything else is thereby proven to resolve from
// the WAL tuples and the index alone.
func newTestAdapter(t *testing.T) *Adapter {
	t.Helper()
	return newTestAdapterWithIndex(t, newTestIndex(t))
}

// newTestAdapterWithIndex is newTestAdapter over a caller-supplied index, so a
// test can hand the same store to two adapters and simulate a restart.
func newTestAdapterWithIndex(t *testing.T, index *identity.Store) *Adapter {
	t.Helper()
	return &Adapter{
		streamer: &cdc.WalStreamer{},
		index:    index,
		log:      slog.Default(),
		queryOwner: func(context.Context, string) (string, string, error) {
			t.Error("unexpected queryOwner call")
			return "", "", errors.New("unexpected queryOwner call")
		},
		queryIdent: func(context.Context, string) (string, error) {
			t.Error("unexpected queryIdent call")
			return "", errors.New("unexpected queryIdent call")
		},
		readElement: func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
			t.Error("unexpected readElement call")
			return nil, errors.New("unexpected readElement call")
		},
		readFullSubmodel: func(context.Context, string, *walOverlay) (aastypes.ISubmodel, error) {
			t.Error("unexpected readFullSubmodel call")
			return nil, errors.New("unexpected readFullSubmodel call")
		},
	}
}

// newTestIndex opens an empty identity index in a temp directory.
func newTestIndex(t *testing.T) *identity.Store {
	t.Helper()
	store, err := identity.Open(filepath.Join(t.TempDir(), "identity.db"), identity.Options{})
	if err != nil {
		t.Fatalf("open identity index: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// applyIndexNow stages a transaction and immediately confirms its checkpoint,
// collapsing the two halves of the steady-state sequence into one call. Tests
// that care about the split use stageIndex and flushIndex directly; the rest
// only want the resulting on-disk state and say so with this.
func (a *Adapter) applyIndexNow(tg cdc.TxGroup) error {
	if err := a.stageIndex(tg); err != nil {
		return err
	}
	return a.flushIndex(tg.CommitLSN)
}

// putSubmodel records a surrogate→identifier mapping in the index, standing in
// for the index maintenance an earlier transaction would have done.
func putSubmodel(t *testing.T, a *Adapter, surrogate int64, identifier string) {
	t.Helper()
	if err := a.index.Apply(func(w *identity.Writer) error {
		return w.PutSubmodel(surrogate, identifier)
	}); err != nil {
		t.Fatalf("seed submodel %d in index: %v", surrogate, err)
	}
}

// putElement records an element's owner and, for a root, its path — again as an
// earlier transaction's index maintenance would have.
func putElement(t *testing.T, a *Adapter, id, submodelSurrogate, rootID int64, path string) {
	t.Helper()
	if err := a.index.Apply(func(w *identity.Writer) error {
		if err := w.PutElement(id, identity.Element{SubmodelSurrogate: submodelSurrogate, RootID: rootID}); err != nil {
			return err
		}
		if id != rootID {
			return nil
		}
		return w.PutElementPath(id, path)
	}); err != nil {
		t.Fatalf("seed element %d in index: %v", id, err)
	}
}

func change(table string, typ cdc.ChangeType, cols map[string]string) cdc.Change {
	c := cdc.Change{Table: table, Type: typ, Columns: make(map[string][]byte)}
	for k, v := range cols {
		c.Columns[k] = []byte(v)
	}
	return c
}

// A value-only PATCH on a Property touches only property_element, so the commit
// carries no address at all: no idShort path, no submodel identifier. This is
// the case the identity index exists for, and it must resolve owner AND path
// from the index without touching the database — newTestAdapter's query seams
// fail the test if it does.
func TestResolveTouchedRoots_ValueOnlyPatchResolvesFromIndex(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	putElement(t, a, 42, 100, 42, "temperature")

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("property_element", cdc.Update, map[string]string{"id": "42", "value_num": "23"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "42" || got[0].smID != "https://example.com/sm/1" || got[0].typ != cdc.Update {
		t.Errorf("got %+v", got[0])
	}
	if got[0].idShortPath != "temperature" {
		t.Errorf("idShortPath = %q, want %q from the index", got[0].idShortPath, "temperature")
	}
	if n := a.IndexMisses(); n != 0 {
		t.Errorf("IndexMisses = %d, want 0 — the index answered both lookups", n)
	}
}

// A nested element resolves to its root, and the path the event carries is the
// root's — the index stores paths for roots only for exactly that reason.
func TestResolveTouchedRoots_ValueOnlyPatchOnChildResolvesRootPath(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	putElement(t, a, 1, 100, 1, "coll")   // the root
	putElement(t, a, 2, 100, 1, "coll.a") // a child; its path is not stored

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("property_element", cdc.Update, map[string]string{"id": "2"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "1" {
		t.Errorf("rootID = %q, want 1 (the collection root)", got[0].rootID)
	}
	if got[0].idShortPath != "coll" {
		t.Errorf("idShortPath = %q, want the root's path %q", got[0].idShortPath, "coll")
	}
}

// An index miss must not pass as normal: the live query still resolves the
// element (dropping the change would be worse), but it answers as of now rather
// than as of the commit, so the fallback warns and is counted.
func TestResolveTouchedRoots_IndexMissFallsBackToQueryLoudly(t *testing.T) {
	var logged bytes.Buffer
	a := newTestAdapter(t)
	a.log = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		if smeID != "42" {
			t.Errorf("queryOwner called with smeID %q, want 42", smeID)
		}
		return "https://example.com/sm/1", "42", nil
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("property_element", cdc.Update, map[string]string{"id": "42"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "42" || got[0].smID != "https://example.com/sm/1" {
		t.Errorf("got %+v", got[0])
	}
	// The index is empty here, so BOTH lookups miss: the element owner (which
	// falls back to queryOwner) and the idShort path (which falls back to the
	// read-back idShort). Each miss is counted — that is the point of the
	// counter, and it is how a path miss stops passing as normal.
	if n := a.IndexMisses(); n != 2 {
		t.Errorf("IndexMisses = %d, want 2 (owner + path)", n)
	}
	if !strings.Contains(logged.String(), "identity index miss") {
		t.Errorf("no warning logged for the index miss; got: %s", logged.String())
	}
}

// A submodel_element tuple carries the owner columns itself; only the
// submodel surrogate→identifier lookup remains (served from the cache here).
func TestResolveTouchedRoots_NewRootElementInsert(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "10", "submodel_id": "100", "root_sme_id": "10", "idshort_path": "temperature",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].typ != cdc.Insert {
		t.Errorf("typ = %c, want Insert (SmeCreated)", got[0].typ)
	}
	if got[0].smID != "https://example.com/sm/1" {
		t.Errorf("smID = %q, want cached identifier", got[0].smID)
	}
}

// A submodel surrogate the index cannot resolve falls back to one identifier
// query — the submodel row still exists for every element-only change. The
// query result is deliberately NOT written back into the index: the index is
// maintained from the log, and caching a live answer in it would reintroduce
// "as of now" into the very structure built to avoid it.
func TestResolveTouchedRoots_UnknownSurrogateQueriesIdentifier(t *testing.T) {
	a := newTestAdapter(t)
	a.queryIdent = func(_ context.Context, surrogateID string) (string, error) {
		if surrogateID != "100" {
			t.Errorf("queryIdent called with %q, want 100", surrogateID)
		}
		return "https://example.com/sm/1", nil
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "10", "submodel_id": "100", "root_sme_id": "10", "idshort_path": "temperature",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].smID != "https://example.com/sm/1" {
		t.Errorf("smID = %q, want queried identifier", got[0].smID)
	}
	if n := a.IndexMisses(); n != 1 {
		t.Errorf("IndexMisses = %d, want 1 (the identifier lookup fell back to a query)", n)
	}
	if _, found, _ := a.index.SubmodelIdentifier(100); found {
		t.Error("the query result was written back into the index; it must only be maintained from the log")
	}
}

// Under REPLICA IDENTITY FULL a delete tuple is self-describing: owner and
// idshort_path come from the tuple, no cache warmed by earlier events needed.
func TestResolveTouchedRoots_RootElementDeleteFromFullTuple(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Delete, map[string]string{
			"id": "10", "submodel_id": "100", "root_sme_id": "10", "idshort_path": "temperature",
		}),
		// cascade delete of the detail row in the same commit
		change("property_element", cdc.Delete, map[string]string{"id": "10"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].typ != cdc.Delete {
		t.Errorf("typ = %c, want Delete (SmeDeleted)", got[0].typ)
	}
	if got[0].idShortPath != "temperature" {
		t.Errorf("idShortPath = %q, want %q", got[0].idShortPath, "temperature")
	}
}

// NULL root_sme_id (absent column) means the element is its own root —
// mirroring BaSyx Go's COALESCE(root_sme_id, id).
func TestResolveTouchedRoots_NullRootSmeIDIsOwnRoot(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "10", "submodel_id": "100", "idshort_path": "temperature",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "10" {
		t.Errorf("rootID = %q, want own id 10", got[0].rootID)
	}
}

// A delete tuple without owner columns (WAL backlog written before REPLICA
// IDENTITY FULL took effect) is unresolvable and must not query the DB —
// the row is gone.
func TestResolveTouchedRoots_DeleteWithoutOwnerColumnsUnresolvable(t *testing.T) {
	a := newTestAdapter(t)
	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Delete, map[string]string{"id": "99"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 0 {
		t.Fatalf("got %d resolved elements, want 0 (unresolvable pre-FULL delete)", len(got))
	}
}

func TestResolveTouchedRoots_CollectionCreateDedupesToOneEvent(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")

	// Collection (id=1, root of itself) with two children (id=2, id=3), all
	// sharing root_sme_id=1, as BaSyx Go would write them in one transaction.
	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "coll",
		}),
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "2", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "coll.a",
		}),
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "3", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "coll.b",
		}),
		change("property_element", cdc.Insert, map[string]string{"id": "2"}),
		change("property_element", cdc.Insert, map[string]string{"id": "3"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1 (deduped to the collection root)", len(got))
	}
	if got[0].rootID != "1" || got[0].typ != cdc.Insert {
		t.Errorf("got %+v, want rootID=1, typ=Insert", got[0])
	}
}

func TestResolveTouchedRoots_ChildUpdateResolvesToRootNotChild(t *testing.T) {
	a := newTestAdapter(t)
	// An existing collection (root id=1) with an existing child (id=2); only
	// the child's property_element row changes in this transaction, so the
	// owner comes from one live query.
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		return "https://example.com/sm/1", "1", nil
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("property_element", cdc.Update, map[string]string{"id": "2"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "1" {
		t.Errorf("rootID = %q, want 1 (the collection root, not the child)", got[0].rootID)
	}
	if got[0].typ != cdc.Update {
		t.Errorf("typ = %c, want Update (SmeUpdated) — the root's own row was not touched", got[0].typ)
	}
}

// A submodel_element Update tuple (e.g. renaming an element's idShort) carries
// the owner columns itself and defaults to SmeUpdated — same fast path as an
// Insert, no live query.
func TestResolveTouchedRoots_SubmodelElementUpdateUsesTupleOwner(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Update, map[string]string{
			"id": "10", "submodel_id": "100", "root_sme_id": "10", "idshort_path": "temperature",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "10" || got[0].smID != "https://example.com/sm/1" {
		t.Errorf("got %+v, want rootID=10 and the cached identifier", got[0])
	}
	if got[0].typ != cdc.Update {
		t.Errorf("typ = %c, want Update (an Update tuple is not a root create/delete)", got[0].typ)
	}
}

// If the submodel surrogate→identifier lookup fails (cold cache + query error),
// the element is dropped silently rather than emitting an event with an empty
// submodel id — exercises resolveSMEOwner's rowInfo-hit-but-!ok branch.
func TestResolveTouchedRoots_DropsElementWhenIdentifierLookupFails(t *testing.T) {
	a := newTestAdapter(t)
	a.queryIdent = func(context.Context, string) (string, error) {
		return "", errors.New("db unavailable")
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element", cdc.Insert, map[string]string{
			"id": "10", "submodel_id": "100", "root_sme_id": "10", "idshort_path": "temperature",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 0 {
		t.Fatalf("got %d resolved elements, want 0 (identifier lookup failed)", len(got))
	}
}

// A detail-table-only change whose owner live query fails is dropped, not
// emitted with a stale/empty owner — exercises resolveSMEOwner's queryOwner
// error branch.
func TestResolveTouchedRoots_DropsElementWhenOwnerQueryFails(t *testing.T) {
	a := newTestAdapter(t)
	a.queryOwner = func(context.Context, string) (string, string, error) {
		return "", "", errors.New("db unavailable")
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("property_element", cdc.Update, map[string]string{"id": "42"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 0 {
		t.Fatalf("got %d resolved elements, want 0 (owner query failed)", len(got))
	}
}

// submodel_element_payload keys on submodel_element_id (separate FK, like
// multilanguage_property_value); a change on it resolves to its element's root
// via one live query.
func TestResolveTouchedRoots_PayloadTableResolvesViaFKColumn(t *testing.T) {
	a := newTestAdapter(t)
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		if smeID != "8" {
			t.Errorf("queryOwner called with smeID %q, want 8", smeID)
		}
		return "https://example.com/sm/1", "8", nil
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element_payload", cdc.Update, map[string]string{
			"submodel_element_id": "8",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "8" || got[0].typ != cdc.Update {
		t.Errorf("got %+v, want rootID=8, typ=Update", got[0])
	}
}

// submodel_element_semantic_id_reference_key keys on reference_id, which points
// at submodel_element_semantic_id_reference.id — transitively the SME id. A
// change resolves via that column through one live query.
func TestResolveTouchedRoots_SemanticIDKeyTableResolvesViaReferenceID(t *testing.T) {
	a := newTestAdapter(t)
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		if smeID != "9" {
			t.Errorf("queryOwner called with smeID %q, want 9", smeID)
		}
		return "https://example.com/sm/1", "9", nil
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("submodel_element_semantic_id_reference_key", cdc.Insert, map[string]string{
			"reference_id": "9",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "9" {
		t.Errorf("rootID = %q, want 9", got[0].rootID)
	}
}

// With REPLICA IDENTITY FULL on multilanguage_property_value, a bare value
// DELETE (reset to empty list) carries submodel_element_id; the element row
// still exists, so one live query resolves it to an SmeUpdated on its root.
func TestResolveTouchedRoots_MLPValueDeleteResolvesViaFKColumn(t *testing.T) {
	a := newTestAdapter(t)
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		if smeID != "5" {
			t.Errorf("queryOwner called with smeID %q, want 5", smeID)
		}
		return "https://example.com/sm/1", "5", nil
	}

	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("multilanguage_property_value", cdc.Delete, map[string]string{
			"id": "7", "submodel_element_id": "5", "language": "de", "text": "alt",
		}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 1 {
		t.Fatalf("got %d resolved elements, want 1", len(got))
	}
	if got[0].rootID != "5" || got[0].typ != cdc.Update {
		t.Errorf("got %+v, want rootID=5, typ=Update", got[0])
	}
}

// A pre-FULL MLP value DELETE tuple carries only its own per-language-row PK;
// without the FK column it stays unresolvable and must not query.
func TestResolveTouchedRoots_MLPValueDeleteWithoutFKColumnUnresolvable(t *testing.T) {
	a := newTestAdapter(t)
	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("multilanguage_property_value", cdc.Delete, map[string]string{"id": "7"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 0 {
		t.Fatalf("got %d resolved elements, want 0 (unresolvable MLP delete)", len(got))
	}
}

func TestResolveTouchedRoots_UnmonitoredTableIgnored(t *testing.T) {
	a := newTestAdapter(t)
	tg := cdc.TxGroup{Changes: []cdc.Change{
		change("some_other_table", cdc.Update, map[string]string{"id": "1"}),
	}}

	got := a.resolveTouchedRoots(context.Background(), tg)
	if len(got) != 0 {
		t.Fatalf("got %d resolved elements, want 0 (unmonitored table)", len(got))
	}
}

func TestHandleTransaction_SubmodelTableChange_SkipsElementResolution(t *testing.T) {
	a := newTestAdapter(t)
	// tg.Tables["submodel"] is true, but no Change actually targets the
	// "submodel" table — this must take the existing root-table branch (which
	// finds nothing and returns nil) rather than falling through to element
	// resolution, and must not resolve anything (the query seams would fail
	// the test). A checkpoint-only item is emitted to advance the durable
	// checkpoint.
	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Tables:    map[string]bool{"submodel": true, "submodel_element": true},
		Changes: []cdc.Change{
			change("submodel_element", cdc.Insert, map[string]string{"id": "1"}),
		},
	}

	ch := make(chan mirror.StreamItem)
	var lastSent pglogrepl.LSN

	done := make(chan error, 1)
	go func() {
		done <- a.handleTransaction(context.Background(), tg, ch, &lastSent)
	}()

	select {
	case item := <-ch:
		if !item.CheckpointOnly {
			t.Fatalf("expected checkpoint-only item, got %+v", item)
		}
	case err := <-done:
		if err != nil {
			t.Fatalf("handleTransaction returned error: %v", err)
		}
	}
	// The goroutine must complete without error.
	if err := <-done; err != nil {
		t.Fatalf("handleTransaction returned error: %v", err)
	}
	if lastSent != pglogrepl.LSN(600) {
		t.Errorf("lastSent = %s, want 600 (checkpoint-only item must advance)", lastSent)
	}
}

// A commit resolving to several roots emits several StreamItems, but only the
// LAST one may carry the commit's own LSN as checkpoint: mirror.Run stores
// each item's checkpoint right after publishing it, so an earlier item
// carrying the commit LSN would, after a crash between the items, resume PAST
// the commit and permanently drop the remaining events. Earlier items must
// carry the previous checkpoint so the whole commit is replayed instead
// (at-least-once).
func TestHandleElementChanges_OnlyLastItemCarriesCommitLSN(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")

	// Two distinct roots deleted in one commit (delete events need no DB
	// read-back). Reachable via e.g. PATCH /submodels/{id}/$value touching
	// multiple top-level elements in one transaction.
	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("submodel_element", cdc.Delete, map[string]string{
				"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "a",
			}),
			change("submodel_element", cdc.Delete, map[string]string{
				"id": "2", "submodel_id": "100", "root_sme_id": "2", "idshort_path": "b",
			}),
		},
	}

	ch := make(chan mirror.StreamItem, 2)
	lastSent := pglogrepl.LSN(500) // checkpoint of the previous commit

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("handleElementChanges returned error: %v", err)
	}
	close(ch)

	var items []mirror.StreamItem
	for item := range ch {
		items = append(items, item)
	}
	if len(items) != 2 {
		t.Fatalf("got %d items, want 2", len(items))
	}

	if got := cdc.LSNFromCheckpoint(items[0].Checkpoint); got != pglogrepl.LSN(500) {
		t.Errorf("first item checkpoint = %s, want 500 (previous commit — replay-safe)", got)
	}
	if got := cdc.LSNFromCheckpoint(items[1].Checkpoint); got != pglogrepl.LSN(600) {
		t.Errorf("last item checkpoint = %s, want 600 (the commit LSN)", got)
	}
	if lastSent != pglogrepl.LSN(600) {
		t.Errorf("lastSent = %s, want 600 after the commit's final item", lastSent)
	}

	// The delete events must carry the element's idShort path so a deleted
	// element is distinguishable from a deleted submodel on the wire.
	first, ok := items[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("item 0 is %T, want *event.SubmodelEvent", items[0].Event)
	}
	if first.Type != event.SmeDeleted || first.ElementIDShortPath != "a" {
		t.Errorf("item 0 = {Type:%v Path:%q}, want SmeDeleted with path \"a\"", first.Type, first.ElementIDShortPath)
	}
}

// handleElementChange builds an SmeCreated event from the element read back by
// id after an Insert. The element carries its idShort so the payload reference
// is submodel-id/idShort, not the bare submodel id.
func TestHandleElementChange_InsertBuildsSmeCreated(t *testing.T) {
	a := newTestAdapter(t)
	idShort := "temperature"
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(&idShort)
	a.readElement = func(_ context.Context, rootID string, _ *walOverlay) (aastypes.ISubmodelElement, error) {
		if rootID != "10" {
			t.Errorf("readElement called with rootID %q, want 10", rootID)
		}
		return prop, nil
	}

	ev, err := a.handleElementChange(context.Background(), resolvedElement{
		rootID: "10", smID: "https://example.com/sm/1", typ: cdc.Insert,
	}, time.Time{}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	se, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", ev)
	}
	if se.Type != event.SmeCreated {
		t.Errorf("Type = %v, want SmeCreated", se.Type)
	}
	if se.SubmodelID != "https://example.com/sm/1" {
		t.Errorf("SubmodelID = %q, want the owning submodel", se.SubmodelID)
	}
	if se.Element != prop {
		t.Error("Element not set to the read-back element")
	}
}

// handleElementChange builds an SmeUpdated event for an Update — same read-back
// path as Insert, different event type.
func TestHandleElementChange_UpdateBuildsSmeUpdated(t *testing.T) {
	a := newTestAdapter(t)
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return prop, nil
	}

	ev, err := a.handleElementChange(context.Background(), resolvedElement{
		rootID: "10", smID: "https://example.com/sm/1", typ: cdc.Update,
	}, time.Time{}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	se, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", ev)
	}
	if se.Type != event.SmeUpdated {
		t.Errorf("Type = %v, want SmeUpdated", se.Type)
	}
}

// Create/update element events must carry ElementIDShortPath, not only the
// read-back Element. The payload layer papers over a missing path by falling
// back to Element.IDShort() (see event.submodelObservableRef), which is why
// the mirroring adapter looked correct — but the bridge's router reads
// SubmodelEvent.ElementIDShortPath directly as the change path, and an empty
// one makes an element change indistinguishable from a submodel-level event:
// it is then fanned out to EVERY BasicEventElement registration of the
// submodel instead of the matching ones.
//
// The resolved root is always a top-level element (resolveTouchedRoots
// collapses over root_sme_id), so its idShort path is its idShort.
func TestHandleElementChange_SetsElementIDShortPath(t *testing.T) {
	for _, tc := range []struct {
		name     string
		typ      cdc.ChangeType
		wantType event.SubmodelEventType
	}{
		{"insert", cdc.Insert, event.SmeCreated},
		{"update", cdc.Update, event.SmeUpdated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newTestAdapter(t)
			idShort := "Container"
			prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
			prop.SetIDShort(&idShort)
			a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
				return prop, nil
			}

			ev, err := a.handleElementChange(context.Background(), resolvedElement{
				rootID: "10", smID: "https://example.com/sm/1", typ: tc.typ,
			}, time.Time{}, nil)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			se := ev.(*event.SubmodelEvent)
			if se.Type != tc.wantType {
				t.Errorf("Type = %v, want %v", se.Type, tc.wantType)
			}
			if se.ElementIDShortPath != "Container" {
				t.Errorf("ElementIDShortPath = %q, want %q", se.ElementIDShortPath, "Container")
			}
		})
	}
}

// Precedence: when the commit carried the element's own submodel_element
// tuple, its idshort_path column wins over the read-back element's idShort.
// The column is what the database recorded; the idShort is a reconstruction
// that happens to be exact for top-level roots. Pinned so a later refactor
// cannot quietly invert the order — the two agree for every root the current
// schema produces, so nothing else would catch the swap.
func TestHandleElementChange_PrefersWALIDShortPath(t *testing.T) {
	a := newTestAdapter(t)
	idShort := "Reconstructed"
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	prop.SetIDShort(&idShort)
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return prop, nil
	}

	ev, err := a.handleElementChange(context.Background(), resolvedElement{
		rootID: "10", smID: "https://example.com/sm/1", typ: cdc.Update,
		idShortPath: "FromWAL",
	}, time.Time{}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ev.(*event.SubmodelEvent).ElementIDShortPath; got != "FromWAL" {
		t.Errorf("ElementIDShortPath = %q, want the WAL tuple's path", got)
	}
}

// Both path sources can be empty: submodel_element.id_short is nullable
// and a detail-table-only commit carries no submodel_element tuple.
// The event is still emitted (dropping it would lose a change), but the empty
// path must not pass silently — it is the exact degradation this code
// prevents, so it is logged as a warning.
func TestHandleElementChange_EmptyPathIsWarnedNotDropped(t *testing.T) {
	var logged bytes.Buffer
	a := newTestAdapter(t)
	a.log = slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelWarn}))
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return aastypes.NewProperty(aastypes.DataTypeDefXSDString), nil // no idShort
	}

	ev, err := a.handleElementChange(context.Background(), resolvedElement{
		rootID: "10", smID: "https://example.com/sm/1", typ: cdc.Update,
	}, time.Time{}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ev == nil {
		t.Fatal("event dropped; an unresolvable path must not lose the change")
	}
	if !strings.Contains(logged.String(), "without idShort path") {
		t.Errorf("no warning logged for an empty idShort path; got: %s", logged.String())
	}
}

// resolveTouchedRoots must carry the WAL tuple's idshort_path for non-delete
// roots too, not only for deletes — otherwise handleElementChange has nothing
// authoritative to prefer.
func TestResolveTouchedRoots_CarriesIDShortPathForUpdates(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 1, "https://example.com/sm/1")

	roots := a.resolveTouchedRoots(context.Background(), cdc.TxGroup{
		Changes: []cdc.Change{
			change("submodel_element", cdc.Update, map[string]string{
				"id": "10", "submodel_id": "1", "idshort_path": "Container",
			}),
		},
	})
	if len(roots) != 1 {
		t.Fatalf("roots = %d, want 1", len(roots))
	}
	if roots[0].idShortPath != "Container" {
		t.Errorf("idShortPath = %q, want %q", roots[0].idShortPath, "Container")
	}
}

// A read-back failure returns an error (not a silent drop): handleElementChanges
// aborts the stream so the commit is replayed on restart, preserving
// at-least-once — there is no minimal-element fallback to degrade to.
func TestHandleElementChange_ReadFailureReturnsError(t *testing.T) {
	a := newTestAdapter(t)
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return nil, errors.New("row gone")
	}

	ev, err := a.handleElementChange(context.Background(), resolvedElement{
		rootID: "10", smID: "https://example.com/sm/1", typ: cdc.Insert,
	}, time.Time{}, nil)
	if ev != nil {
		t.Fatalf("event = %v, want nil", ev)
	}
	if err == nil {
		t.Fatal("want error on read failure, got nil")
	}
}

// A delete builds an SmeDeleted carrying the idShort path captured from the
// delete tuple, and never reads the DB (the row is gone).
func TestHandleElementChange_DeleteBuildsSmeDeletedWithPath(t *testing.T) {
	a := newTestAdapter(t)

	ev, err := a.handleElementChange(context.Background(), resolvedElement{
		rootID: "10", smID: "https://example.com/sm/1", typ: cdc.Delete, idShortPath: "temperature",
	}, time.Time{}, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	se, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", ev)
	}
	if se.Type != event.SmeDeleted {
		t.Errorf("Type = %v, want SmeDeleted", se.Type)
	}
	if se.ElementIDShortPath != "temperature" {
		t.Errorf("ElementIDShortPath = %q, want %q", se.ElementIDShortPath, "temperature")
	}
	if se.Element != nil {
		t.Errorf("Element = %v, want nil for a delete", se.Element)
	}
}

// A read-back failure mid-commit aborts before any item is emitted and leaves
// lastSent unchanged: mirror's stored checkpoint still precedes this commit, so
// a restart replays it (at-least-once) instead of advancing past it and losing
// the event permanently.
func TestHandleElementChanges_ReadFailureAbortsAndReplays(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return nil, errors.New("db unavailable")
	}

	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("submodel_element", cdc.Insert, map[string]string{
				"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "a",
			}),
		},
	}

	ch := make(chan mirror.StreamItem, 1)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err == nil {
		t.Fatal("want error (read failure must abort the stream for replay), got nil")
	}
	select {
	case item := <-ch:
		t.Fatalf("expected nothing emitted, got %+v", item)
	default:
	}
	if lastSent != pglogrepl.LSN(500) {
		t.Errorf("lastSent = %s, want 500 (must not advance past the failed commit)", lastSent)
	}
}

// A commit whose changes resolve to no root element (e.g. only unmonitored
// tables) emits a checkpoint-only item so the durable checkpoint advances.
func TestHandleElementChanges_NoResolvableRootsEmitsCheckpointOnly(t *testing.T) {
	a := newTestAdapter(t)
	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("some_other_table", cdc.Update, map[string]string{"id": "1"}),
		},
	}

	ch := make(chan mirror.StreamItem, 1)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	select {
	case item := <-ch:
		if !item.CheckpointOnly {
			t.Fatalf("expected checkpoint-only item, got %+v", item)
		}
	default:
		t.Fatal("expected a checkpoint-only item, got nothing")
	}
	if lastSent != pglogrepl.LSN(600) {
		t.Errorf("lastSent = %s, want 600 (checkpoint-only item must advance)", lastSent)
	}
}
