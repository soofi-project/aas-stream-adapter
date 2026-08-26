package route

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// oneItemSource emits exactly one StreamItem, then closes the channel — the
// minimal mirror.SourceAdapter for pinning mirror.Run's behavior around a
// single commit.
type oneItemSource struct {
	item mirror.StreamItem
}

func (s *oneItemSource) Name() string { return "one-item-source" }

func (s *oneItemSource) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	ch := make(chan mirror.StreamItem, 1)
	ch <- s.item
	close(ch)
	return ch, nil
}

// recordingPublisher counts Publish calls, safe for concurrent reads while
// mirror.Run is still draining in another goroutine.
type recordingPublisher struct {
	mu        sync.Mutex
	published int
}

func (p *recordingPublisher) Name() string { return "recording-publisher" }

func (p *recordingPublisher) Publish(context.Context, event.Event, string) error {
	p.mu.Lock()
	p.published++
	p.mu.Unlock()
	return nil
}

func (p *recordingPublisher) Close() error { return nil }

func (p *recordingPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.published
}

// TestPipelineBarrier_BlocksRouteUntilMaintainerAppliesCommit is the
// deterministic regression pin for issue #178: a real BasicEventElementRouter
// wired to a Barrier must not route a SmCreated event until the Maintainer
// (simulated here by the test goroutine) has applied the same commit to the
// Index and advanced the watermark. No sleeps beyond the final bounded wait
// for Run to return — the ordering is enforced by the watermark itself, not
// by goroutine scheduling.
func TestPipelineBarrier_BlocksRouteUntilMaintainerAppliesCommit(t *testing.T) {
	const submodelID = "urn:sm:barrier"
	const commitID = "10_1"

	sme := &event.SubmodelEvent{
		Type:     event.SmCreated,
		Submodel: submodelWithBEE(submodelID, "Prop_A", "t1"),
	}
	src := &oneItemSource{item: mirror.StreamItem{
		Event:      sme,
		Checkpoint: mirror.Checkpoint("cp-1"),
		CommitID:   commitID,
	}}

	watermark := NewWatermark(func(a, b string) int {
		if a == b {
			return 0
		}
		if a < b {
			return -1
		}
		return 1
	})
	index := NewIndex()
	router := &BasicEventElementRouter{Index: index, Barrier: watermark, BarrierTimeout: 5 * time.Second}
	pub := &recordingPublisher{}
	store := &memStore{}

	runErrCh := make(chan error, 1)
	go func() { runErrCh <- mirror.Run(context.Background(), src, router, pub, store, nil) }()

	// The barrier has not been satisfied yet: Run must still be blocked in
	// Await, so nothing has been routed or checkpointed.
	select {
	case err := <-runErrCh:
		t.Fatalf("Run returned (%v) before the watermark was advanced, want it still blocked in Await", err)
	case <-time.After(100 * time.Millisecond):
	}
	if got := pub.count(); got != 0 {
		t.Fatalf("published = %d before Advance, want 0 (Run must still be blocked)", got)
	}
	if got := store.storedLen(); got != 0 {
		t.Fatalf("stored checkpoints = %d before Advance, want 0 (Run must still be blocked)", got)
	}

	// Simulate the Maintainer: apply the same commit to the Index, then
	// advance the watermark past it. Only after both does Await release.
	index.Apply(sme)
	watermark.Advance(commitID)

	select {
	case err := <-runErrCh:
		if !errors.Is(err, mirror.ErrSourceTerminated) {
			t.Fatalf("Run = %v, want ErrSourceTerminated (source closed cleanly)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the watermark was advanced")
	}

	if got := pub.count(); got != 1 {
		t.Errorf("published = %d, want 1 (the registration applied before Advance must now match)", got)
	}
	if got := store.storedLen(); got != 1 || string(store.storedAt(0)) != "cp-1" {
		t.Errorf("stored checkpoints = %d (last %q), want 1 (cp-1)", got, store.storedAt(0))
	}
}

// TestPipelineBarrier_NilBarrierReproducesTodaysSilentDrop pins today's
// behavior (Barrier == nil, the pre-fix router) as a control: with no
// synchronization, the Pipeline can route before the Maintainer has applied
// the same commit's registrations — the event is silently dropped, and the
// checkpoint still advances, permanently losing it. This test exists to make
// the contrast with the barrier case explicit, not to assert the drop is
// desirable.
func TestPipelineBarrier_NilBarrierReproducesTodaysSilentDrop(t *testing.T) {
	const submodelID = "urn:sm:barrier-control"

	sme := &event.SubmodelEvent{
		Type:     event.SmCreated,
		Submodel: submodelWithBEE(submodelID, "Prop_A", "t1"),
	}
	src := &oneItemSource{item: mirror.StreamItem{
		Event:      sme,
		Checkpoint: mirror.Checkpoint("cp-1"),
		CommitID:   "10_1",
	}}

	// Index starts empty and is never populated: no Barrier means nothing
	// forces the Pipeline to wait for the Maintainer's Index.Apply, so this
	// reproduces the "unlucky race" branch from the finding doc directly.
	router := &BasicEventElementRouter{Index: NewIndex()}
	pub := &recordingPublisher{}
	store := &memStore{}

	err := mirror.Run(context.Background(), src, router, pub, store, nil)
	if !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Fatalf("Run = %v, want ErrSourceTerminated", err)
	}

	if got := pub.count(); got != 0 {
		t.Errorf("published = %d, want 0 (no registration was ever applied)", got)
	}
	if got := store.storedLen(); got != 1 || string(store.storedAt(0)) != "cp-1" {
		t.Errorf("stored checkpoints = %d (last %q), want 1 (cp-1) — the checkpoint still advances despite the silent drop", got, store.storedAt(0))
	}
}
