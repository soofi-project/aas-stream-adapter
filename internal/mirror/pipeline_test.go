package mirror

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// --- in-memory test doubles ---

// scriptedSource emits a fixed sequence of StreamItems, then closes the
// channel. It records the checkpoint it was resumed from.
type scriptedSource struct {
	items []StreamItem
	from  Checkpoint
}

func (s *scriptedSource) Name() string { return "scripted" }

func (s *scriptedSource) Start(ctx context.Context, from Checkpoint) (<-chan StreamItem, error) {
	s.from = from
	ch := make(chan StreamItem, len(s.items))
	for _, it := range s.items {
		ch <- it
	}
	close(ch)
	return ch, nil
}

// recordingPublisher records every published event in order. If failAt is set
// (1-based), Publish returns errPublish on that call without recording it.
type recordingPublisher struct {
	published []event.Event
	failAt    int
	calls     int
}

var errPublish = errors.New("publish failed")

func (p *recordingPublisher) Name() string { return "recording" }

func (p *recordingPublisher) Publish(ctx context.Context, ev event.Event) error {
	p.calls++
	if p.failAt != 0 && p.calls == p.failAt {
		return errPublish
	}
	p.published = append(p.published, ev)
	return nil
}

func (p *recordingPublisher) Close() error { return nil }

// memStore is an in-memory CheckpointStore recording the stored checkpoints.
type memStore struct {
	initial Checkpoint
	stored  []Checkpoint
}

func (s *memStore) Load(ctx context.Context) (Checkpoint, error) { return s.initial, nil }
func (s *memStore) Store(ctx context.Context, cp Checkpoint) error {
	s.stored = append(s.stored, cp)
	return nil
}
func (s *memStore) Close() error { return nil }

func ev(name string) event.Event { return stubEvent{changeType: name, occurredAt: time.Now()} }

func changeTypes(evs []event.Event) []string {
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = e.ChangeType()
	}
	return out
}

func cpStrings(cps []Checkpoint) []string {
	out := make([]string, len(cps))
	for i, c := range cps {
		out[i] = string(c)
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// --- tests ---

func TestRunResumesSourceFromLoadedCheckpoint(t *testing.T) {
	src := &scriptedSource{}
	store := &memStore{initial: Checkpoint("cp-T4")}

	if err := Run(context.Background(), src, &recordingPublisher{}, store); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
	if string(src.from) != "cp-T4" {
		t.Errorf("source resumed from %q, want %q", string(src.from), "cp-T4")
	}
}

func TestRunPublishesInOrderThenCheckpointsAfterEach(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-1")},
		{Event: ev("AAS_UPDATED"), Checkpoint: Checkpoint("cp-2")},
		{Event: ev("AAS_DELETED"), Checkpoint: Checkpoint("cp-3")},
	}}
	pub := &recordingPublisher{}
	store := &memStore{}

	if err := Run(context.Background(), src, pub, store); err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	wantEvents := []string{"AAS_CREATED", "AAS_UPDATED", "AAS_DELETED"}
	if got := changeTypes(pub.published); !equalStrings(got, wantEvents) {
		t.Errorf("published = %v, want %v", got, wantEvents)
	}
	wantCps := []string{"cp-1", "cp-2", "cp-3"}
	if got := cpStrings(store.stored); !equalStrings(got, wantCps) {
		t.Errorf("stored checkpoints = %v, want %v", got, wantCps)
	}
}

func TestRunReturnsPublishError(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-1")},
		{Event: ev("AAS_UPDATED"), Checkpoint: Checkpoint("cp-2")},
	}}
	pub := &recordingPublisher{failAt: 2}
	store := &memStore{}

	err := Run(context.Background(), src, pub, store)
	if !errors.Is(err, errPublish) {
		t.Fatalf("Run error = %v, want errPublish", err)
	}
	// Only the first event was published and checkpointed; the failing one
	// must not advance the checkpoint.
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1"}) {
		t.Errorf("stored checkpoints = %v, want [cp-1]", got)
	}
}

func TestRunReturnsNilWhenStreamEnds(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-1")},
	}}
	if err := Run(context.Background(), src, &recordingPublisher{}, &memStore{}); err != nil {
		t.Errorf("Run returned %v, want nil on clean stream end", err)
	}
}
