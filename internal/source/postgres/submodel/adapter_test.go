package submodel

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func TestAdapterImplementsSourceAdapter(t *testing.T) {
	a := &Adapter{}
	var _ mirror.SourceAdapter = a
}

func TestHandleDeleteUnderFull(t *testing.T) {
	a := newTestAdapter(t)
	a.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	ts := time.Date(2026, 7, 3, 8, 0, 0, 0, time.UTC)

	del := cdc.Change{
		Type:  cdc.Delete,
		Table: "submodel",
		Columns: map[string][]byte{
			"id":                  []byte("42"),
			"submodel_identifier": []byte("https://example.com/sm/1"),
		},
	}

	ev := a.handleDelete(del, ts)
	se, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", ev)
	}
	if se.Type != event.SmDeleted {
		t.Errorf("Type = %v, want SmDeleted", se.Type)
	}
	if se.Submodel.ID() != "https://example.com/sm/1" {
		t.Errorf("Submodel id = %q, want https://example.com/sm/1", se.Submodel.ID())
	}
}

func TestHandleDeleteBacklogDefaultIdentity(t *testing.T) {
	a := newTestAdapter(t)
	a.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	ts := time.Date(2026, 7, 3, 8, 0, 0, 0, time.UTC)

	del := cdc.Change{
		Type:  cdc.Delete,
		Table: "submodel",
		Columns: map[string][]byte{
			"id": []byte("42"),
		},
	}

	ev := a.handleDelete(del, ts)
	se, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", ev)
	}
	if se.Submodel.ID() != "" {
		t.Errorf("expected empty id for unresolvable backlog delete, got %q", se.Submodel.ID())
	}
}

// A backlog DELETE without the identifier column resolves from the index — and,
// unlike the process-local cache this used to depend on, it does so on a cold
// process. The index is on disk, so a restart between the commit and its
// processing no longer turns the delete into an event with an empty id.
func TestHandleDeleteResolvesSurrogateAcrossRestart(t *testing.T) {
	index := newTestIndex(t)

	// First process: the submodel's insert is applied to the index.
	first := newTestAdapterWithIndex(t, index)
	first.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := first.applyIndexNow(cdc.TxGroup{
		CommitLSN: pglogrepl.LSN(100),
		Changes: []cdc.Change{
			change("submodel", cdc.Insert, map[string]string{
				"id": "42", "submodel_identifier": "https://example.com/sm/1",
			}),
		},
	}); err != nil {
		t.Fatalf("applyIndexNow: %v", err)
	}

	// Restart: a fresh adapter over the same store, with nothing in memory.
	second := newTestAdapterWithIndex(t, index)
	second.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	ts := time.Date(2026, 7, 3, 8, 0, 0, 0, time.UTC)

	del := cdc.Change{
		Type:  cdc.Delete,
		Table: "submodel",
		Columns: map[string][]byte{
			"id": []byte("42"),
		},
	}

	ev := second.handleDelete(del, ts)
	se, ok := ev.(*event.SubmodelEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.SubmodelEvent", ev)
	}
	if se.Submodel.ID() != "https://example.com/sm/1" {
		t.Errorf("Submodel id = %q, want https://example.com/sm/1", se.Submodel.ID())
	}
}
