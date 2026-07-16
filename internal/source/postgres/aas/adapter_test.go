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

// TestNewMinimalAASSerializes guards against a regression of the panic fixed
// alongside the PostgreSQL AAS smoke test (#109): newMinimalAAS is the
// fallback event.AasEvent.AAS emitted whenever a post-write read-back fails
// (handleInsert/handleUpdate/handleDelete), and jsonization.ToJsonable panics
// with a nil pointer dereference if it is ever built with a nil
// AssetInformation — a required field of AssetAdministrationShell, not an
// optional one. This exercises the exact serialization path
// internal/sink/kafka.Publisher.publish calls (via event.ToIDTAPayload),
// without needing Docker or a real read failure to trigger it.
func TestNewMinimalAASSerializes(t *testing.T) {
	aas := newMinimalAAS("https://example.com/aas/1")
	if aas.AssetInformation() == nil {
		t.Fatal("newMinimalAAS: AssetInformation is nil — jsonization.ToJsonable will panic on this")
	}

	ev := &event.AasEvent{Type: event.AasCreated, AAS: aas, Timestamp: time.Now()}
	if _, err := event.ToIDTAPayload(ev, event.LoadChangeTypeSemantics()); err != nil {
		t.Fatalf("ToIDTAPayload(newMinimalAAS(...)) = %v, want no error", err)
	}
}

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
