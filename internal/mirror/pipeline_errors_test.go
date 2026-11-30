package mirror

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// These tests pin how Run ends when a step before publishing fails: the
// failing item's checkpoint is never stored, so the change is retried after a
// restart, and a cancelled context is a clean shutdown, not an error.

var errStep = errors.New("step failed")

// barrierRouter is a passthrough Router with an EventBarrier whose Await is
// scripted, and a RoutedConfirmer recording what it was told.
type barrierRouter struct {
	await     func(ctx context.Context) error
	routeErr  error
	routed    int
	confirmed []string
}

func (r *barrierRouter) Await(ctx context.Context, _ StreamItem) error {
	return r.await(ctx)
}

func (r *barrierRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	r.routed++
	if r.routeErr != nil {
		return nil, r.routeErr
	}
	return []RoutedEvent{{Event: ev}}, nil
}

func (r *barrierRouter) ConfirmRouted(commitID string) { r.confirmed = append(r.confirmed, commitID) }

func twoItems() *scriptedSource {
	return &scriptedSource{items: []StreamItem{
		{Event: ev("A"), Checkpoint: Checkpoint("cp-1"), CommitID: "1"},
		{Event: ev("B"), Checkpoint: Checkpoint("cp-2"), CommitID: "2"},
	}}
}

// A barrier error aborts Run before the item is routed: nothing is
// published, stored or confirmed for it.
func TestRunStopsOnBarrierError(t *testing.T) {
	r := &barrierRouter{await: func(context.Context) error { return errStep }}
	pub, store := &recordingPublisher{}, &memStore{}

	err := Run(context.Background(), twoItems(), r, pub, store, nil)

	if !errors.Is(err, errStep) {
		t.Fatalf("Run = %v, want the barrier's error", err)
	}
	if r.routed != 0 || len(pub.published) != 0 || len(store.stored) != 0 || len(r.confirmed) != 0 {
		t.Errorf("routed %d, published %d, stored %v, confirmed %v; want nothing",
			r.routed, len(pub.published), cpStrings(store.stored), r.confirmed)
	}
}

// A shutdown while the barrier waits ends Run cleanly (nil), without storing
// the waiting item's checkpoint.
func TestRunShutdownWhileBarrierWaits(t *testing.T) {
	waiting := make(chan struct{})
	r := &barrierRouter{await: func(ctx context.Context) error {
		close(waiting)
		<-ctx.Done()
		return ctx.Err()
	}}
	store := &memStore{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, twoItems(), r, &recordingPublisher{}, store, nil) }()

	<-waiting
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil on shutdown", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	if len(store.stored) != 0 || len(r.confirmed) != 0 {
		t.Errorf("stored %v, confirmed %v; want nothing", cpStrings(store.stored), r.confirmed)
	}
}

// A router error aborts Run at that item. Items before it stay stored and
// confirmed; the failing item is neither stored nor confirmed.
func TestRunStopsOnRouterError(t *testing.T) {
	calls := 0
	r := &barrierRouter{}
	r.await = func(context.Context) error {
		calls++
		if calls == 2 {
			r.routeErr = errStep
		}
		return nil
	}
	pub, store := &recordingPublisher{}, &memStore{}

	err := Run(context.Background(), twoItems(), r, pub, store, nil)

	if !errors.Is(err, errStep) {
		t.Fatalf("Run = %v, want the router's error", err)
	}
	if got := cpStrings(store.stored); len(got) != 1 || got[0] != "cp-1" {
		t.Errorf("stored %v, want [cp-1]", got)
	}
	if len(r.confirmed) != 1 || r.confirmed[0] != "1" {
		t.Errorf("confirmed %v, want [1]", r.confirmed)
	}
	if len(pub.published) != 1 {
		t.Errorf("published %d, want 1", len(pub.published))
	}
}

type failingLoadStore struct{ memStore }

func (s *failingLoadStore) Load(context.Context) (Checkpoint, error) { return nil, errStep }

type failingStartSource struct{ scriptedSource }

func (s *failingStartSource) Start(context.Context, Checkpoint) (<-chan StreamItem, error) {
	return nil, errStep
}

// Run reports a checkpoint store that cannot load and a source that cannot
// start, before anything is read.
func TestRunReportsLoadAndStartErrors(t *testing.T) {
	if err := Run(context.Background(), twoItems(), PassthroughRouter{}, &recordingPublisher{}, &failingLoadStore{}, nil); !errors.Is(err, errStep) {
		t.Errorf("Run with failing Load = %v, want its error", err)
	}
	if err := Run(context.Background(), &failingStartSource{}, PassthroughRouter{}, &recordingPublisher{}, &memStore{}, nil); !errors.Is(err, errStep) {
		t.Errorf("Run with failing Start = %v, want its error", err)
	}
}

// oversizeTopicPublisher refuses every event on a routed topic as too large.
type oversizeTopicPublisher struct{ recordingPublisher }

func (p *oversizeTopicPublisher) PublishTo(context.Context, string, event.Event, event.Envelope) error {
	return &EventTooLargeError{Sink: "fake", Size: 5000, Limit: 1000, Hint: "FAKE_LIMIT"}
}

// The oversize halt names the routed topic, not the sink's default, when the
// event was routed to one.
func TestRunOversizeNamesRoutedTopic(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "7"}}}
	err := Run(context.Background(), src, topicRouter{topic: "bee/topic"}, &oversizeTopicPublisher{}, &memStore{}, nil)
	if !errors.Is(err, ErrEventTooLarge) {
		t.Fatalf("Run = %v, want ErrEventTooLarge", err)
	}
	if !strings.Contains(err.Error(), "to bee/topic ") {
		t.Errorf("error %q does not name the routed topic", err)
	}
}

// itemRecordingBarrier records the items Run hands to Await.
type itemRecordingBarrier struct {
	PassthroughRouter
	items []StreamItem
}

func (b *itemRecordingBarrier) Await(_ context.Context, it StreamItem) error {
	b.items = append(b.items, it)
	return nil
}

// Run hands Await the whole item, so the barrier sees the commit's
// ChangesRegistrations mark (#248) next to its CommitID.
func TestRunPassesItemToBarrier(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SME_UPDATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "7", ChangesRegistrations: true},
		{Event: ev("SME_UPDATED"), Checkpoint: Checkpoint("cp-2"), CommitID: "8"},
	}}
	b := &itemRecordingBarrier{}
	if err := Run(context.Background(), src, b, &recordingPublisher{}, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run = %v", err)
	}
	if len(b.items) != 2 || !b.items[0].ChangesRegistrations || b.items[0].CommitID != "7" || b.items[1].ChangesRegistrations {
		t.Errorf("Await saw %+v, want the marked commit 7 then the unmarked 8", b.items)
	}
}
