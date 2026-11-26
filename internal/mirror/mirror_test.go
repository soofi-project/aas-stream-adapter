package mirror

import (
	"context"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// stubEvent is a minimal event.Event used to populate StreamItems in tests.
type stubEvent struct {
	changeType string
	occurredAt time.Time
}

func (e stubEvent) ChangeType() string    { return e.changeType }
func (e stubEvent) OccurredAt() time.Time { return e.occurredAt }

var _ event.Event = stubEvent{}

// stubSource implements SourceAdapter: it records the checkpoint it was
// resumed from and emits a single StreamItem.
type stubSource struct {
	name string
	from Checkpoint
}

func (s *stubSource) Name() string { return s.name }

func (s *stubSource) Start(ctx context.Context, from Checkpoint) (<-chan StreamItem, error) {
	s.from = from
	ch := make(chan StreamItem, 1)
	ch <- StreamItem{Event: stubEvent{changeType: "AAS_CREATED"}, Checkpoint: Checkpoint("cp-1")}
	close(ch)
	return ch, nil
}

// stubPublisher implements Publisher.
type stubPublisher struct {
	name      string
	published []event.Event
}

func (p *stubPublisher) Name() string { return p.name }
func (p *stubPublisher) Publish(ctx context.Context, ev event.Event, _ event.Envelope) error {
	p.published = append(p.published, ev)
	return nil
}
func (p *stubPublisher) Close() error { return nil }

// stubStore implements CheckpointStore.
type stubStore struct {
	cp Checkpoint
}

func (s *stubStore) Load(ctx context.Context) (Checkpoint, error) { return s.cp, nil }
func (s *stubStore) Store(ctx context.Context, cp Checkpoint) error {
	s.cp = cp
	return nil
}
func (s *stubStore) Close() error { return nil }

// Compile-time assertions that the stubs satisfy the contracts.
var (
	_ SourceAdapter   = (*stubSource)(nil)
	_ Publisher       = (*stubPublisher)(nil)
	_ CheckpointStore = (*stubStore)(nil)
)

func TestCheckpointIsOpaqueBytes(t *testing.T) {
	cp := Checkpoint("mongo-resume-token")
	if string(cp) != "mongo-resume-token" {
		t.Fatalf("Checkpoint should round-trip as bytes, got %q", string(cp))
	}
}

func TestStreamItemCouplesEventAndCheckpoint(t *testing.T) {
	ev := stubEvent{changeType: "AAS_UPDATED"}
	it := StreamItem{Event: ev, Checkpoint: Checkpoint("cp-5")}

	if it.Event.ChangeType() != "AAS_UPDATED" {
		t.Errorf("StreamItem.Event not carried: got %q", it.Event.ChangeType())
	}
	if string(it.Checkpoint) != "cp-5" {
		t.Errorf("StreamItem.Checkpoint not carried: got %q", string(it.Checkpoint))
	}
}

func TestSourceAdapterReceivesResumeCheckpoint(t *testing.T) {
	src := &stubSource{name: "stub"}

	ch, err := src.Start(context.Background(), Checkpoint("resume-here"))
	if err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if string(src.from) != "resume-here" {
		t.Errorf("Start did not receive resume checkpoint: got %q", string(src.from))
	}

	it, ok := <-ch
	if !ok {
		t.Fatal("expected one StreamItem before channel close")
	}
	if it.Event.ChangeType() != "AAS_CREATED" {
		t.Errorf("unexpected event: %q", it.Event.ChangeType())
	}
}
