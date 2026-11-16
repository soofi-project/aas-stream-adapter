package aas

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func walAasRow(typ cdc.ChangeType, surrogate, id string) cdc.Change {
	return cdc.Change{Type: typ, Table: "aas", Columns: map[string][]byte{"id": []byte(surrogate), "aas_id": []byte(id)}}
}

type run struct {
	items []mirror.StreamItem
	last  pglogrepl.LSN
}

func runTx(t *testing.T, tg cdc.TxGroup, last pglogrepl.LSN) run {
	t.Helper()
	r := run{}
	a := &Adapter{
		log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		read: func(_ context.Context, id string) (aastypes.IAssetAdministrationShell, error) {
			return newMinimalAAS(id), nil
		},
		confirm: func(pglogrepl.LSN) {},
	}
	ch := make(chan mirror.StreamItem)
	done := make(chan struct{})
	go func() {
		for it := range ch {
			r.items = append(r.items, it)
		}
		close(done)
	}()
	r.last = last
	if err := a.handleTransaction(context.Background(), tg, ch, &r.last); err != nil {
		t.Fatalf("handleTransaction: %v", err)
	}
	close(ch)
	<-done
	return r
}

func aasTypeID(t *testing.T, it mirror.StreamItem) (event.AasEventType, string) {
	t.Helper()
	ae, ok := it.Event.(*event.AasEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.AasEvent", it.Event)
	}
	return ae.Type, ae.AAS.ID()
}

func TestHandleTransaction_PutIsOneUpdated(t *testing.T) {
	r := runTx(t, cdc.TxGroup{CommitLSN: 200, CommitTime: time.Now(), Tables: map[string]bool{"aas": true},
		Changes: []cdc.Change{walAasRow(cdc.Delete, "1", "aas/1"), walAasRow(cdc.Insert, "2", "aas/1")}}, 100)
	if len(r.items) != 1 {
		t.Fatalf("got %d items, want 1", len(r.items))
	}
	if typ, id := aasTypeID(t, r.items[0]); typ != event.AasUpdated || id != "aas/1" {
		t.Fatalf("got %v %q, want AasUpdated aas/1", typ, id)
	}
}

func TestHandleTransaction_CreateAndDelete(t *testing.T) {
	r := runTx(t, cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"aas": true},
		Changes: []cdc.Change{walAasRow(cdc.Insert, "2", "aas/1")}}, 100)
	if typ, _ := aasTypeID(t, r.items[0]); typ != event.AasCreated {
		t.Errorf("insert only: %v, want AasCreated", typ)
	}
	r = runTx(t, cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"aas": true},
		Changes: []cdc.Change{walAasRow(cdc.Delete, "2", "aas/1")}}, 100)
	if typ, _ := aasTypeID(t, r.items[0]); typ != event.AasDeleted {
		t.Errorf("delete only: %v, want AasDeleted", typ)
	}
}

func TestHandleTransaction_NoOutcomeIsCheckpointOnly(t *testing.T) {
	r := runTx(t, cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"aas": true},
		Changes: []cdc.Change{walAasRow(cdc.Insert, "2", "aas/1"), walAasRow(cdc.Delete, "2", "aas/1")}}, 100)
	if len(r.items) != 1 || !r.items[0].CheckpointOnly || r.last != 200 {
		t.Fatalf("items=%+v last=%v, want one checkpoint-only item and last 200", r.items, r.last)
	}
}

func TestHandleTransaction_TwoEntitiesCheckpointRule(t *testing.T) {
	r := runTx(t, cdc.TxGroup{CommitLSN: 200, Tables: map[string]bool{"aas": true}, Changes: []cdc.Change{
		walAasRow(cdc.Delete, "1", "aas/a"), walAasRow(cdc.Insert, "3", "aas/b"), walAasRow(cdc.Insert, "2", "aas/a"),
	}}, 100)
	if len(r.items) != 2 {
		t.Fatalf("got %d items, want 2", len(r.items))
	}
	if typ, id := aasTypeID(t, r.items[0]); typ != event.AasUpdated || id != "aas/a" {
		t.Errorf("item 0 = %v %q", typ, id)
	}
	if typ, id := aasTypeID(t, r.items[1]); typ != event.AasCreated || id != "aas/b" {
		t.Errorf("item 1 = %v %q", typ, id)
	}
	if got := cdc.LSNFromCheckpoint(r.items[0].Checkpoint); got != 100 {
		t.Errorf("item 0 checkpoint = %v, want 100", got)
	}
	if got := cdc.LSNFromCheckpoint(r.items[1].Checkpoint); got != 200 {
		t.Errorf("item 1 checkpoint = %v, want 200", got)
	}
	if r.last != 200 {
		t.Errorf("last = %v, want 200", r.last)
	}
}
