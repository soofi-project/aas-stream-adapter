package submodel

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// newWholeEntityTestAdapter is newTestAdapter with wholeEntity mode enabled
// and a readFullSubmodel seam that fails the test unless a case overrides it.
func newWholeEntityTestAdapter(t *testing.T) *Adapter {
	t.Helper()
	a := newTestAdapter(t)
	a.wholeEntity = true
	a.readFullSubmodel = func(context.Context, string, *walOverlay) (aastypes.ISubmodel, error) {
		t.Error("unexpected readFullSubmodel call")
		return nil, errors.New("unexpected readFullSubmodel call")
	}
	return a
}

// A detail-table-only change (property_element) in whole-entity mode must
// read back and emit the whole submodel as SmUpdated, not a per-element
// SmeUpdated — this is the behavior the bridge's route index depends on to
// react to element-only writes (BaSyx Go never bumps the submodel row for
// those).
func TestHandleElementChanges_WholeEntityMode_DetailChangeEmitsSmUpdated(t *testing.T) {
	a := newWholeEntityTestAdapter(t)
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		return "https://example.com/sm/1", "42", nil
	}
	wantSM := aastypes.NewSubmodel("https://example.com/sm/1")
	var gotSmID string
	a.readFullSubmodel = func(_ context.Context, smID string, _ *walOverlay) (aastypes.ISubmodel, error) {
		gotSmID = smID
		return wantSM, nil
	}

	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("property_element", cdc.Update, map[string]string{"id": "42"}),
		},
	}

	ch := make(chan mirror.StreamItem, 1)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	close(ch)

	var items []mirror.StreamItem
	for item := range ch {
		items = append(items, item)
	}
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	se, ok := items[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", items[0].Event)
	}
	if se.Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated", se.Type)
	}
	if se.Submodel != wantSM {
		t.Error("Submodel not set to the value returned by readFullSubmodel")
	}
	if gotSmID != "https://example.com/sm/1" {
		t.Errorf("readFullSubmodel called with smID %q, want the owning submodel id", gotSmID)
	}
}

// The same fixture in default mode (wholeEntity: false) must still emit the
// element-granular SmeUpdated as before — a regression guard proving
// whole-entity mode does not change default behavior.
func TestHandleElementChanges_DefaultMode_DetailChangeEmitsSmeUpdated(t *testing.T) {
	a := newTestAdapter(t)
	a.queryOwner = func(_ context.Context, smeID string) (string, string, error) {
		return "https://example.com/sm/1", "42", nil
	}
	prop := aastypes.NewProperty(aastypes.DataTypeDefXSDString)
	a.readElement = func(context.Context, string, *walOverlay) (aastypes.ISubmodelElement, error) {
		return prop, nil
	}

	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("property_element", cdc.Update, map[string]string{"id": "42"}),
		},
	}

	ch := make(chan mirror.StreamItem, 1)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	close(ch)

	var items []mirror.StreamItem
	for item := range ch {
		items = append(items, item)
	}
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	se, ok := items[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", items[0].Event)
	}
	if se.Type != event.SmeUpdated {
		t.Errorf("Type = %v, want SmeUpdated (default mode must be unaffected)", se.Type)
	}
}

// A transaction touching multiple distinct roots under the same submodel, in
// whole-entity mode, must produce exactly ONE SmUpdated — not one per root —
// which is the core behavior this task exists to fix.
func TestHandleElementChanges_WholeEntityMode_MultipleRootsSameSubmodel_OneEvent(t *testing.T) {
	a := newWholeEntityTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	callCount := 0
	sm := aastypes.NewSubmodel("https://example.com/sm/1")
	a.readFullSubmodel = func(_ context.Context, smID string, _ *walOverlay) (aastypes.ISubmodel, error) {
		callCount++
		return sm, nil
	}

	// Two distinct roots (id=1 and id=2) both under submodel surrogate 100,
	// inserted in one commit.
	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("submodel_element", cdc.Insert, map[string]string{
				"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "a",
			}),
			change("submodel_element", cdc.Insert, map[string]string{
				"id": "2", "submodel_id": "100", "root_sme_id": "2", "idshort_path": "b",
			}),
		},
	}

	ch := make(chan mirror.StreamItem, 2)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	close(ch)

	var items []mirror.StreamItem
	for item := range ch {
		items = append(items, item)
	}
	if len(items) != 1 {
		t.Fatalf("got %d items, want exactly 1 (deduped by submodel)", len(items))
	}
	if callCount != 1 {
		t.Errorf("readFullSubmodel called %d times, want 1", callCount)
	}
	se, ok := items[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", items[0].Event)
	}
	if se.Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated", se.Type)
	}
	if got := cdc.LSNFromCheckpoint(items[0].Checkpoint); got != pglogrepl.LSN(600) {
		t.Errorf("checkpoint = %s, want the commit LSN 600 (only item in the commit)", got)
	}
}

// A resolved root classified as a Delete still produces SmUpdated in
// whole-entity mode, never SmeDeleted or SmDeleted: a deleted child leaves
// the submodel present, so the post-change tree is the correct event.
func TestHandleElementChanges_WholeEntityMode_DeleteRootEmitsSmUpdated(t *testing.T) {
	a := newWholeEntityTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	sm := aastypes.NewSubmodel("https://example.com/sm/1")
	a.readFullSubmodel = func(_ context.Context, smID string, _ *walOverlay) (aastypes.ISubmodel, error) {
		return sm, nil
	}

	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("submodel_element", cdc.Delete, map[string]string{
				"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "a",
			}),
		},
	}

	ch := make(chan mirror.StreamItem, 1)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	close(ch)

	var items []mirror.StreamItem
	for item := range ch {
		items = append(items, item)
	}
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	se, ok := items[0].Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", items[0].Event)
	}
	if se.Type != event.SmUpdated {
		t.Errorf("Type = %v, want SmUpdated (never SmeDeleted/SmDeleted in whole-entity mode)", se.Type)
	}
}

// A transaction touching roots under two distinct submodels, in whole-entity
// mode, emits one SmUpdated per submodel (not deduped down to one) and still
// preserves the checkpoint-splitting invariant across the two items: only the
// last carries the commit's own LSN, the first carries the previous
// checkpoint.
func TestHandleElementChanges_WholeEntityMode_MultipleSubmodels_OnePerSubmodel(t *testing.T) {
	a := newWholeEntityTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	putSubmodel(t, a, 200, "https://example.com/sm/2")
	sm1 := aastypes.NewSubmodel("https://example.com/sm/1")
	sm2 := aastypes.NewSubmodel("https://example.com/sm/2")
	var gotSmIDs []string
	a.readFullSubmodel = func(_ context.Context, smID string, _ *walOverlay) (aastypes.ISubmodel, error) {
		gotSmIDs = append(gotSmIDs, smID)
		switch smID {
		case "https://example.com/sm/1":
			return sm1, nil
		case "https://example.com/sm/2":
			return sm2, nil
		default:
			t.Fatalf("readFullSubmodel called with unexpected smID %q", smID)
			return nil, nil
		}
	}

	// Root id=1 under submodel 100, root id=2 under submodel 200, in one commit.
	tg := cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(600),
		Changes: []cdc.Change{
			change("submodel_element", cdc.Insert, map[string]string{
				"id": "1", "submodel_id": "100", "root_sme_id": "1", "idshort_path": "a",
			}),
			change("submodel_element", cdc.Insert, map[string]string{
				"id": "2", "submodel_id": "200", "root_sme_id": "2", "idshort_path": "b",
			}),
		},
	}

	ch := make(chan mirror.StreamItem, 2)
	lastSent := pglogrepl.LSN(500)

	if err := a.handleElementChanges(context.Background(), tg, ch, &lastSent, newWalOverlay(tg.Changes)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	close(ch)

	var items []mirror.StreamItem
	for item := range ch {
		items = append(items, item)
	}
	if len(items) != 2 {
		t.Fatalf("got %d items, want 2 (one per distinct submodel)", len(items))
	}
	if len(gotSmIDs) != 2 || gotSmIDs[0] != "https://example.com/sm/1" || gotSmIDs[1] != "https://example.com/sm/2" {
		t.Errorf("readFullSubmodel called with %v, want [sm/1 sm/2] in first-seen order", gotSmIDs)
	}
	for i, item := range items {
		se, ok := item.Event.(*event.SubmodelEvent)
		if !ok {
			t.Fatalf("item %d event is %T, want *event.SubmodelEvent", i, item.Event)
		}
		if se.Type != event.SmUpdated {
			t.Errorf("item %d Type = %v, want SmUpdated", i, se.Type)
		}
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
}

// A readFullSubmodel failure in whole-entity mode aborts the commit and
// returns an error, mirroring TestHandleElementChanges_ReadFailureAbortsAndReplays
// for the default path: nothing is emitted and lastSent does not advance, so
// the commit replays on restart (at-least-once).
func TestHandleElementChanges_WholeEntityMode_ReadFailureReturnsError(t *testing.T) {
	a := newWholeEntityTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	a.readFullSubmodel = func(context.Context, string, *walOverlay) (aastypes.ISubmodel, error) {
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
