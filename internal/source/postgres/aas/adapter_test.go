package aas

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

func TestAdapterImplementsSourceAdapter(t *testing.T) {
	a := &Adapter{}
	var _ mirror.SourceAdapter = a
}

func TestHandleDeleteUnderFull(t *testing.T) {
	a := &Adapter{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := time.Date(2026, 7, 3, 8, 0, 0, 0, time.UTC)

	del := cdc.Change{
		Type:  cdc.Delete,
		Table: "aas",
		Columns: map[string][]byte{
			"id":     []byte("42"),
			"aas_id": []byte("https://example.com/aas/1"),
		},
	}

	ev := a.handleDelete(del, ts)
	ae, ok := ev.(*event.AasEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.AasEvent", ev)
	}
	if ae.Type != event.AasDeleted {
		t.Errorf("Type = %v, want AasDeleted", ae.Type)
	}
	if ae.AAS.ID() != "https://example.com/aas/1" {
		t.Errorf("AAS id = %q, want https://example.com/aas/1", ae.AAS.ID())
	}
	if ae.Timestamp != ts {
		t.Errorf("Timestamp = %v, want %v", ae.Timestamp, ts)
	}
}

func TestHandleDeleteBacklogDefaultIdentity(t *testing.T) {
	a := &Adapter{log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := time.Date(2026, 7, 3, 8, 0, 0, 0, time.UTC)

	// DELETE under REPLICA IDENTITY default (only PK column).
	del := cdc.Change{
		Type:  cdc.Delete,
		Table: "aas",
		Columns: map[string][]byte{
			"id": []byte("42"),
		},
	}

	ev := a.handleDelete(del, ts)
	ae, ok := ev.(*event.AasEvent)
	if !ok {
		t.Fatalf("event is %T, want *event.AasEvent", ev)
	}
	if ae.AAS.ID() != "" {
		t.Errorf("expected empty id for unresolvable backlog delete, got %q", ae.AAS.ID())
	}
}
