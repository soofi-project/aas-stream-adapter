package submodel

import (
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/identity"
)

// stagedTx is one transaction's worth of submodel_element/submodel changes,
// spelled as the WAL would carry them.
func stagedTx(lsn pglogrepl.LSN, cs ...cdc.Change) cdc.TxGroup {
	return cdc.TxGroup{CommitLSN: lsn, Changes: cs}
}

// A staged transaction answers as if it had been written: the transactions that
// follow it must see it, or the index would report the state of two commits ago
// for as long as one is unconfirmed.
func TestPendingIndex_OverlayBeatsTheStore(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	putElement(t, a, 42, 100, 42, "temperature")

	if err := a.stageIndex(stagedTx(200,
		change("submodel", cdc.Update, map[string]string{
			"id": "100", "submodel_identifier": "https://example.com/sm/renamed",
		}),
		change("submodel_element", cdc.Update, map[string]string{
			"id": "42", "submodel_id": "100", "root_sme_id": "42", "idshort_path": "renamed",
		}),
	)); err != nil {
		t.Fatalf("stageIndex: %v", err)
	}

	if got := a.indexElementPath("42"); got != "renamed" {
		t.Errorf("path = %q, want the staged %q", got, "renamed")
	}
	if got, ok := a.indexSubmodelIdentifier("100"); !ok || got != "https://example.com/sm/renamed" {
		t.Errorf("identifier = (%q, %v), want the staged one", got, ok)
	}
	// The store is untouched until the checkpoint is confirmed.
	if got, _, _ := a.index.ElementPath(42); got != "temperature" {
		t.Errorf("stored path = %q, want the unchanged %q", got, "temperature")
	}
}

// A staged delete must read as "absent", not fall through to the entry bbolt
// still holds: that entry describes a row the transaction removed.
func TestPendingIndex_TombstoneIsAMissNotAFallThrough(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "https://example.com/sm/1")
	putElement(t, a, 42, 100, 42, "temperature")

	if err := a.stageIndex(stagedTx(200,
		change("submodel", cdc.Delete, map[string]string{
			"id": "100", "submodel_identifier": "https://example.com/sm/1",
		}),
		change("submodel_element", cdc.Delete, map[string]string{
			"id": "42", "submodel_id": "100", "root_sme_id": "42", "idshort_path": "temperature",
		}),
	)); err != nil {
		t.Fatalf("stageIndex: %v", err)
	}

	if _, _, ok := a.indexSMEOwner("42"); ok {
		t.Error("a staged element delete still resolved an owner")
	}
	if _, ok := a.indexSubmodelIdentifier("100"); ok {
		t.Error("a staged submodel delete still resolved an identifier")
	}
	if got := a.indexElementPath("42"); got != "" {
		t.Errorf("path = %q, want empty for a staged delete", got)
	}
	// Falling back to a live query is the defined behaviour for a miss, and the
	// counter is how a miss stays visible.
	if n := a.IndexMisses(); n != 1 {
		t.Errorf("IndexMisses = %d, want 1 — the tombstoned path lookup", n)
	}
}

// The newest staged transaction wins, and only the newest: an entry rewritten
// twice must not resurrect its earlier value when the older transaction is
// searched.
func TestPendingIndex_NewestStagedTransactionWins(t *testing.T) {
	a := newTestAdapter(t)
	putElement(t, a, 42, 100, 42, "first")

	for i, path := range []string{"second", "third"} {
		if err := a.stageIndex(stagedTx(pglogrepl.LSN(200+i),
			change("submodel_element", cdc.Update, map[string]string{
				"id": "42", "submodel_id": "100", "root_sme_id": "42", "idshort_path": path,
			}),
		)); err != nil {
			t.Fatalf("stageIndex(%s): %v", path, err)
		}
	}
	if got := a.indexElementPath("42"); got != "third" {
		t.Errorf("path = %q, want the newest staged %q", got, "third")
	}
}

// flushThrough writes only what the confirmed checkpoint covers, and records
// the last *fully* flushed commit as the position — never the checkpoint
// itself, which for a non-final item of a multi-event commit names an older
// transaction than the one being written.
func TestPendingIndex_FlushesOnlyUpToTheConfirmedCheckpoint(t *testing.T) {
	a := newTestAdapter(t)

	for _, tc := range []struct {
		lsn       pglogrepl.LSN
		id, ident string
	}{
		{100, "1", "https://example.com/sm/1"},
		{200, "2", "https://example.com/sm/2"},
		{300, "3", "https://example.com/sm/3"},
	} {
		if err := a.stageIndex(stagedTx(tc.lsn,
			change("submodel", cdc.Insert, map[string]string{
				"id": tc.id, "submodel_identifier": tc.ident,
			}),
		)); err != nil {
			t.Fatalf("stageIndex(%d): %v", tc.lsn, err)
		}
	}

	// A checkpoint between two commits flushes the earlier ones only.
	if err := a.flushIndex(pglogrepl.LSN(250)); err != nil {
		t.Fatalf("flushIndex: %v", err)
	}
	for _, id := range []int64{1, 2} {
		if _, found, _ := a.index.SubmodelIdentifier(id); !found {
			t.Errorf("submodel %d not written, want it flushed", id)
		}
	}
	if _, found, _ := a.index.SubmodelIdentifier(3); found {
		t.Error("submodel 3 written, want it still staged past the checkpoint")
	}
	if pos, _, _ := a.index.Position(); pos != 200 {
		t.Errorf("position = %d, want 200 — the last fully flushed commit, not the checkpoint 250", pos)
	}
	// Still readable while staged, so resolution does not notice the split.
	if got, ok := a.indexSubmodelIdentifier("3"); !ok || got != "https://example.com/sm/3" {
		t.Errorf("staged submodel 3 = (%q, %v), want it readable from the overlay", got, ok)
	}

	if err := a.flushIndex(pglogrepl.LSN(300)); err != nil {
		t.Fatalf("flushIndex: %v", err)
	}
	if pos, _, _ := a.index.Position(); pos != 300 {
		t.Errorf("position = %d, want 300", pos)
	}
}

// A checkpoint confirmed before its transaction was staged is the one ordering
// the two goroutines do not fix between them: mirror.Run can store and confirm
// while the stream goroutine is still staging the same commit. The watermark
// makes staging flush it instead of leaving it behind forever — which after an
// idle restart would look like an index behind the checkpoint and cost a full
// re-seed.
func TestPendingIndex_ConfirmBeforeStageStillFlushes(t *testing.T) {
	a := newTestAdapter(t)

	if err := a.flushIndex(pglogrepl.LSN(200)); err != nil {
		t.Fatalf("flushIndex: %v", err)
	}
	if err := a.stageIndex(stagedTx(200,
		change("submodel", cdc.Insert, map[string]string{
			"id": "1", "submodel_identifier": "https://example.com/sm/1",
		}),
	)); err != nil {
		t.Fatalf("stageIndex: %v", err)
	}

	if _, found, _ := a.index.SubmodelIdentifier(1); !found {
		t.Error("the transaction stayed staged although its checkpoint was already confirmed")
	}
	if pos, _, _ := a.index.Position(); pos != 200 {
		t.Errorf("position = %d, want 200", pos)
	}
}

// The recorder and the store's Writer are driven by the same maintenance code,
// so the ops replayed on flush must reproduce exactly what the overlay reported.
func TestPendingTx_RecordsThroughTheMutatorInterface(t *testing.T) {
	var _ identity.Mutator = (*pendingTx)(nil)

	tx := newPendingTx(1)
	if err := applyElementChange(tx, change("submodel_element", cdc.Insert, map[string]string{
		"id": "7", "submodel_id": "3", "idshort_path": "solo",
	})); err != nil {
		t.Fatalf("applyElementChange: %v", err)
	}
	if len(tx.ops) != 2 {
		t.Errorf("recorded %d ops, want 2 (element + path)", len(tx.ops))
	}
	if e, ok := tx.elements[7]; !ok || e.value.RootID != 7 || e.value.SubmodelSurrogate != 3 {
		t.Errorf("element overlay = %+v, want root 7 in submodel 3", e)
	}
	if p, ok := tx.paths[7]; !ok || p.value != "solo" {
		t.Errorf("path overlay = %+v, want \"solo\"", p)
	}
}
