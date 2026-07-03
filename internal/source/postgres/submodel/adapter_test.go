package submodel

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

func TestSurrogateCacheSetGet(t *testing.T) {
	c := newSurrogateCache()
	c.Set("1", "https://example.com/sm/1")
	c.Set("2", "https://example.com/sm/2")

	val, ok := c.Get("1")
	if !ok {
		t.Fatal("expected to find key 1")
	}
	if val != "https://example.com/sm/1" {
		t.Errorf("got %q, want https://example.com/sm/1", val)
	}
}

func TestSurrogateCacheGetUnknown(t *testing.T) {
	c := newSurrogateCache()
	_, ok := c.Get("999")
	if ok {
		t.Error("expected false for unknown key")
	}
}

func TestSurrogateCacheOverwrite(t *testing.T) {
	c := newSurrogateCache()
	c.Set("1", "old-value")
	c.Set("1", "new-value")

	val, ok := c.Get("1")
	if !ok {
		t.Fatal("expected to find key 1 after overwrite")
	}
	if val != "new-value" {
		t.Errorf("got %q, want new-value", val)
	}
}

func TestSurrogateCacheConcurrentSafe(t *testing.T) {
	c := newSurrogateCache()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			c.Set("key", "val")
		}
		done <- struct{}{}
	}()
	go func() {
		for i := 0; i < 100; i++ {
			c.Get("key")
		}
		done <- struct{}{}
	}()
	<-done
	<-done
}

func TestHandleDeleteUnderFull(t *testing.T) {
	a := &Adapter{
		log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		surrogate: newSurrogateCache(),
	}
	ts := time.Date(2026, 7, 3, 8, 0, 0, 0, time.UTC)

	del := cdc.Change{
		Type:  cdc.Delete,
		Table: "submodel",
		Columns: map[string][]byte{
			"id":                   []byte("42"),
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
	a := &Adapter{
		log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		surrogate: newSurrogateCache(),
	}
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

func TestHandleDeleteWarmCacheFallback(t *testing.T) {
	a := &Adapter{
		log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		surrogate: newSurrogateCache(),
	}
	// Pre-populate the cache from a prior insert/update in this session.
	a.surrogate.Set("42", "https://example.com/sm/1")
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
	if se.Submodel.ID() != "https://example.com/sm/1" {
		t.Errorf("Submodel id = %q, want https://example.com/sm/1", se.Submodel.ID())
	}
}
