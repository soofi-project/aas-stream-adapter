package submodel

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func smRow(typ cdc.ChangeType, surrogate, id string) cdc.Change {
	return change("submodel", typ, map[string]string{"id": surrogate, "submodel_identifier": id})
}

// emitAll runs emitTransaction against a draining receiver and returns the
// items it produced.
func emitAll(t *testing.T, a *Adapter, tg cdc.TxGroup, last pglogrepl.LSN) ([]mirror.StreamItem, pglogrepl.LSN) {
	t.Helper()
	ch := make(chan mirror.StreamItem)
	var items []mirror.StreamItem
	done := make(chan struct{})
	go func() {
		for it := range ch {
			items = append(items, it)
		}
		close(done)
	}()
	lastSent := last
	if err := a.emitTransaction(context.Background(), tg, ch, &lastSent); err != nil {
		t.Fatalf("emitTransaction: %v", err)
	}
	close(ch)
	<-done
	return items, lastSent
}

func withReadBack(a *Adapter) {
	a.readFullSubmodel = func(_ context.Context, id string, _ *walOverlay) (aastypes.ISubmodel, error) {
		return aastypes.NewSubmodel(id), nil
	}
}

func smTypeAndID(t *testing.T, it mirror.StreamItem) (event.SubmodelEventType, string) {
	t.Helper()
	se, ok := it.Event.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", it.Event)
	}
	return se.Type, se.Submodel.ID()
}

// A PUT is a delete of the old row plus an insert of a new one with the same
// business identifier in one transaction: exactly one SmUpdated, with the
// read-back payload.
func TestEmitTransaction_PutIsOneUpdated(t *testing.T) {
	a := newTestAdapter(t)
	withReadBack(a)
	tg := cdc.TxGroup{
		CommitLSN:  200,
		CommitTime: time.Now(),
		Tables:     map[string]bool{"submodel": true},
		Changes: []cdc.Change{
			smRow(cdc.Delete, "10", "https://example.com/sm/1"),
			smRow(cdc.Insert, "11", "https://example.com/sm/1"),
		},
	}
	items, last := emitAll(t, a, tg, 100)
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	if typ, id := smTypeAndID(t, items[0]); typ != event.SmUpdated || id != "https://example.com/sm/1" {
		t.Fatalf("got %v %q, want SmUpdated sm/1", typ, id)
	}
	if last != 200 {
		t.Errorf("lastSent = %v, want 200", last)
	}
}

func TestEmitTransaction_InsertOnlyIsCreatedAndDeleteOnlyIsDeleted(t *testing.T) {
	a := newTestAdapter(t)
	withReadBack(a)
	mk := func(cs ...cdc.Change) cdc.TxGroup {
		return cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"submodel": true}, Changes: cs}
	}
	items, _ := emitAll(t, a, mk(smRow(cdc.Insert, "11", "s")), 100)
	if typ, _ := smTypeAndID(t, items[0]); typ != event.SmCreated {
		t.Errorf("insert only: %v, want SmCreated", typ)
	}
	items, _ = emitAll(t, a, mk(smRow(cdc.Delete, "11", "s")), 100)
	if typ, _ := smTypeAndID(t, items[0]); typ != event.SmDeleted {
		t.Errorf("delete only: %v, want SmDeleted", typ)
	}
}

// Created and removed again inside one commit has no observable effect, but
// the checkpoint must still advance.
func TestEmitTransaction_InsertThenDeleteIsCheckpointOnly(t *testing.T) {
	a := newTestAdapter(t)
	withReadBack(a)
	tg := cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"submodel": true}, Changes: []cdc.Change{
		smRow(cdc.Insert, "11", "s"), smRow(cdc.Delete, "11", "s"),
	}}
	items, last := emitAll(t, a, tg, 100)
	if len(items) != 1 || !items[0].CheckpointOnly {
		t.Fatalf("items = %+v, want one checkpoint-only item", items)
	}
	if last != 200 {
		t.Errorf("lastSent = %v, want 200", last)
	}
}

// Two entities in one commit become two events. Only the last carries the
// commit LSN; the earlier one carries the previous checkpoint, so a crash in
// between replays the commit instead of skipping the second event.
func TestEmitTransaction_TwoEntitiesTwoEventsCheckpointRule(t *testing.T) {
	a := newTestAdapter(t)
	withReadBack(a)
	tg := cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"submodel": true}, Changes: []cdc.Change{
		smRow(cdc.Delete, "10", "sm/a"),
		smRow(cdc.Insert, "12", "sm/b"),
		smRow(cdc.Insert, "11", "sm/a"),
	}}
	items, last := emitAll(t, a, tg, 100)
	if len(items) != 2 {
		t.Fatalf("got %d items, want 2", len(items))
	}
	if typ, id := smTypeAndID(t, items[0]); typ != event.SmUpdated || id != "sm/a" {
		t.Errorf("item 0 = %v %q, want SmUpdated sm/a", typ, id)
	}
	if typ, id := smTypeAndID(t, items[1]); typ != event.SmCreated || id != "sm/b" {
		t.Errorf("item 1 = %v %q, want SmCreated sm/b", typ, id)
	}
	if got := cdc.LSNFromCheckpoint(items[0].Checkpoint); got != 100 {
		t.Errorf("item 0 checkpoint = %v, want the previous LSN 100", got)
	}
	if got := cdc.LSNFromCheckpoint(items[1].Checkpoint); got != 200 {
		t.Errorf("item 1 checkpoint = %v, want the commit LSN 200", got)
	}
	if last != 200 {
		t.Errorf("lastSent = %v, want 200", last)
	}
}

// Under REPLICA IDENTITY default a delete tuple carries only the surrogate id.
// Insert then delete of the same row in one commit must cancel out: the
// delete is resolved from the insert's tuple, not from the index (which only
// knows earlier commits).
func TestEmitTransaction_DefaultIdentityDeleteResolvedFromSameCommit(t *testing.T) {
	a := newTestAdapter(t)
	withReadBack(a)
	del := change("submodel", cdc.Delete, map[string]string{"id": "11"})
	tg := cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"submodel": true}, Changes: []cdc.Change{
		smRow(cdc.Insert, "11", "sm/x"), del,
	}}
	items, _ := emitAll(t, a, tg, 100)
	if len(items) != 1 || !items[0].CheckpointOnly {
		t.Fatalf("items = %+v, want one checkpoint-only item", items)
	}
}

// A delete of a row from an earlier commit resolves through the index.
func TestEmitTransaction_DefaultIdentityDeleteResolvedFromIndex(t *testing.T) {
	a := newTestAdapter(t)
	putSubmodel(t, a, 100, "sm/old")
	del := change("submodel", cdc.Delete, map[string]string{"id": "100"})
	tg := cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"submodel": true}, Changes: []cdc.Change{del}}
	items, _ := emitAll(t, a, tg, 100)
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	if typ, id := smTypeAndID(t, items[0]); typ != event.SmDeleted || id != "sm/old" {
		t.Fatalf("got %v %q, want SmDeleted sm/old", typ, id)
	}
}
