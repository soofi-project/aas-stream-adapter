package conceptdescription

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

// The concept_description primary key is the business identifier, so a PUT
// deletes and re-inserts the same id.
func cdRow(typ cdc.ChangeType, id string) cdc.Change {
	return cdc.Change{Type: typ, Table: "concept_description", Columns: map[string][]byte{"id": []byte(id)}}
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
		read: func(_ context.Context, id string) (aastypes.IConceptDescription, error) {
			return newMinimalCD(id), nil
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

func cdTypeID(t *testing.T, it mirror.StreamItem) (event.ConceptDescriptionEventType, string) {
	t.Helper()
	ce, ok := it.Event.(*event.ConceptDescriptionEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.ConceptDescriptionEvent", it.Event)
	}
	return ce.Type, ce.ConceptDescription.ID()
}

func tx(cs ...cdc.Change) cdc.TxGroup {
	return cdc.TxGroup{CommitLSN: 200, CommitTime: time.Now(), Tables: map[string]bool{"concept_description": true}, Changes: cs}
}

func TestHandleTransaction_PutIsOneUpdated(t *testing.T) {
	r := runTx(t, tx(cdRow(cdc.Delete, "cd/1"), cdRow(cdc.Insert, "cd/1")), 100)
	if len(r.items) != 1 {
		t.Fatalf("got %d items, want 1", len(r.items))
	}
	if typ, id := cdTypeID(t, r.items[0]); typ != event.CdUpdated || id != "cd/1" {
		t.Fatalf("got %v %q, want CdUpdated cd/1", typ, id)
	}
}

func TestHandleTransaction_CreateAndDelete(t *testing.T) {
	r := runTx(t, tx(cdRow(cdc.Insert, "cd/1")), 100)
	if typ, _ := cdTypeID(t, r.items[0]); typ != event.CdCreated {
		t.Errorf("insert only: %v, want CdCreated", typ)
	}
	r = runTx(t, tx(cdRow(cdc.Delete, "cd/1")), 100)
	if typ, _ := cdTypeID(t, r.items[0]); typ != event.CdDeleted {
		t.Errorf("delete only: %v, want CdDeleted", typ)
	}
}

func TestHandleTransaction_NoOutcomeIsCheckpointOnly(t *testing.T) {
	r := runTx(t, tx(cdRow(cdc.Insert, "cd/1"), cdRow(cdc.Delete, "cd/1")), 100)
	if len(r.items) != 1 || !r.items[0].CheckpointOnly || r.last != 200 {
		t.Fatalf("items=%+v last=%v, want one checkpoint-only item and last 200", r.items, r.last)
	}
}

func TestHandleTransaction_TwoEntitiesCheckpointRule(t *testing.T) {
	r := runTx(t, tx(cdRow(cdc.Delete, "cd/a"), cdRow(cdc.Insert, "cd/b"), cdRow(cdc.Insert, "cd/a")), 100)
	if len(r.items) != 2 {
		t.Fatalf("got %d items, want 2", len(r.items))
	}
	if typ, id := cdTypeID(t, r.items[0]); typ != event.CdUpdated || id != "cd/a" {
		t.Errorf("item 0 = %v %q", typ, id)
	}
	if typ, id := cdTypeID(t, r.items[1]); typ != event.CdCreated || id != "cd/b" {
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
