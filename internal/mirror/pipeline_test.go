package mirror

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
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

// recordingPublisher records every published event and commit id in order. If
// failAt is set (1-based), Publish returns errPublish on that call without
// recording it.
type recordingPublisher struct {
	published []event.Event
	commitIDs []string
	envs      []event.Envelope
	failAt    int
	calls     int
}

var errPublish = errors.New("publish failed")

func (p *recordingPublisher) Name() string { return "recording" }

func (p *recordingPublisher) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	p.calls++
	if p.failAt != 0 && p.calls == p.failAt {
		return errPublish
	}
	p.published = append(p.published, ev)
	p.commitIDs = append(p.commitIDs, env.CommitID)
	p.envs = append(p.envs, env)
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

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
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

	if err := Run(context.Background(), src, PassthroughRouter{}, pub, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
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

	err := Run(context.Background(), src, PassthroughRouter{}, pub, store, nil)
	if !errors.Is(err, errPublish) {
		t.Fatalf("Run error = %v, want errPublish", err)
	}
	// Only the first event was published and checkpointed; the failing one
	// must not advance the checkpoint.
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1"}) {
		t.Errorf("stored checkpoints = %v, want [cp-1]", got)
	}
}

func TestRunReturnsErrSourceTerminatedWhenStreamEndsUnexpectedly(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-1")},
	}}
	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Errorf("Run error = %v, want ErrSourceTerminated", err)
	}
}

// --- Router seam ---

func TestPassthroughRouterReturnsEventUnchanged(t *testing.T) {
	e := ev("AAS_CREATED")
	out, err := PassthroughRouter{}.Route(context.Background(), e)
	if err != nil {
		t.Fatalf("Route error: %v", err)
	}
	if len(out) != 1 || out[0].Event != e {
		t.Errorf("Route = %v, want [ev]", out)
	}
	if out[0].Topic != "" || out[0].BrokerRef != "" {
		t.Errorf("Route destination = %q/%q, want default (empty)", out[0].Topic, out[0].BrokerRef)
	}
}

// A checkpoint-only item advances the checkpoint without routing or publishing.
func TestRunCheckpointOnlyItemAdvancesCheckpointWithoutPublishing(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Checkpoint: Checkpoint("cp-1"), CheckpointOnly: true},
		{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-2")},
		{Checkpoint: Checkpoint("cp-3"), CheckpointOnly: true},
	}}
	pub := &recordingPublisher{}
	store := &memStore{}

	if err := Run(context.Background(), src, PassthroughRouter{}, pub, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}

	// Only the non-checkpoint-only item should be published.
	if got := changeTypes(pub.published); !equalStrings(got, []string{"AAS_CREATED"}) {
		t.Errorf("published = %v, want [AAS_CREATED]", got)
	}
	// All three items advance the checkpoint.
	wantCps := []string{"cp-1", "cp-2", "cp-3"}
	if got := cpStrings(store.stored); !equalStrings(got, wantCps) {
		t.Errorf("stored checkpoints = %v, want %v", got, wantCps)
	}
}

// droppingRouter drops every event (a selective router with no matching
// subscription, cf. the BasicEventElementRouter).
type droppingRouter struct{}

func (droppingRouter) Route(context.Context, event.Event) ([]RoutedEvent, error) {
	return nil, nil
}

// A dropped event is not published, but the checkpoint still advances so the
// change is not replayed after a restart.
func TestRunDroppedEventsStillAdvanceCheckpoint(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-1")},
		{Event: ev("AAS_UPDATED"), Checkpoint: Checkpoint("cp-2")},
	}}
	pub := &recordingPublisher{}
	store := &memStore{}

	if err := Run(context.Background(), src, droppingRouter{}, pub, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if got := len(pub.published); got != 0 {
		t.Errorf("published %d events, want 0", got)
	}
	wantCps := []string{"cp-1", "cp-2"}
	if got := cpStrings(store.stored); !equalStrings(got, wantCps) {
		t.Errorf("stored checkpoints = %v, want %v", got, wantCps)
	}
}

// expandingRouter turns one observed change into two outgoing events (cascade
// expansion).
type expandingRouter struct{}

func (expandingRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	return []RoutedEvent{{Event: ev}, {Event: ev}}, nil
}

// An expanded change publishes every outgoing event but checkpoints only once
// (per source item), preserving at-least-once delivery of each element.
func TestRunExpandsEventsAndCheckpointsOnce(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SME_DELETED"), Checkpoint: Checkpoint("cp-1")},
	}}
	pub := &recordingPublisher{}
	store := &memStore{}

	if err := Run(context.Background(), src, expandingRouter{}, pub, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if got := len(pub.published); got != 2 {
		t.Errorf("published %d events, want 2", got)
	}
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1"}) {
		t.Errorf("stored checkpoints = %v, want [cp-1]", got)
	}
}

// --- checkpoint confirmation ---

// confirmingSource is a scriptedSource that also implements
// CheckpointConfirmer, recording every checkpoint the pipeline confirmed.
type confirmingSource struct {
	scriptedSource
	confirmed []Checkpoint
}

func (s *confirmingSource) ConfirmCheckpoint(cp Checkpoint) {
	s.confirmed = append(s.confirmed, cp)
}

var _ CheckpointConfirmer = (*confirmingSource)(nil)

// The confirmation is what lets a source advance state that must never run
// ahead of the resume point, so it has to arrive for every stored checkpoint —
// including the checkpoint-only items, which are the only signal an idle stream
// produces at all.
func TestRunConfirmsEveryStoredCheckpoint(t *testing.T) {
	src := &confirmingSource{scriptedSource: scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1")},
		{Checkpoint: Checkpoint("cp-2"), CheckpointOnly: true},
	}}}
	store := &memStore{}

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if got := cpStrings(src.confirmed); !equalStrings(got, []string{"cp-1", "cp-2"}) {
		t.Errorf("confirmed = %v, want [cp-1 cp-2]", got)
	}
}

// A checkpoint that did not reach the store is not a resume point, so
// confirming it would let the source advance past state a restart would replay.
func TestRunDoesNotConfirmAFailedStore(t *testing.T) {
	src := &confirmingSource{scriptedSource: scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1")},
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-2")},
	}}}
	store := &crashStore{failStoreAt: 2}

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, store, nil); !errors.Is(err, errStore) {
		t.Fatalf("Run error = %v, want errStore", err)
	}
	if got := cpStrings(src.confirmed); !equalStrings(got, []string{"cp-1"}) {
		t.Errorf("confirmed = %v, want [cp-1] — cp-2's store failed", got)
	}
}

// Sources that do not implement the interface are unaffected: the pipeline must
// not require the hook, since only the PostgreSQL submodel source needs it.
func TestRunWithoutCheckpointConfirmer(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1")},
	}}
	store := &memStore{}

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, store, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if got := cpStrings(store.stored); !equalStrings(got, []string{"cp-1"}) {
		t.Errorf("stored checkpoints = %v, want [cp-1]", got)
	}
}

// --- topic-aware publishing ---

// topicRouter routes every event to a fixed topic override.
type topicRouter struct{ topic string }

func (r topicRouter) Route(_ context.Context, ev event.Event) ([]RoutedEvent, error) {
	return []RoutedEvent{{Event: ev, Topic: r.topic}}, nil
}

// recordingTopicPublisher extends recordingPublisher with PublishTo, recording
// the topic of every publish ("" for plain Publish calls).
type recordingTopicPublisher struct {
	recordingPublisher
	topics []string
}

func (p *recordingTopicPublisher) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	p.topics = append(p.topics, "")
	return p.recordingPublisher.Publish(ctx, ev, env)
}

func (p *recordingTopicPublisher) PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	p.topics = append(p.topics, topic)
	return p.recordingPublisher.Publish(ctx, ev, env)
}

var _ TopicPublisher = (*recordingTopicPublisher)(nil)

// A topic override reaches a TopicPublisher via PublishTo.
func TestRunUsesPublishToForTopicOverrides(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")},
	}}
	pub := &recordingTopicPublisher{}

	if err := Run(context.Background(), src, topicRouter{topic: "bee/topic"}, pub, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if !equalStrings(pub.topics, []string{"bee/topic"}) {
		t.Errorf("publish topics = %v, want [bee/topic]", pub.topics)
	}
}

// An empty topic keeps the sink default even on a TopicPublisher.
func TestRunUsesPublishForDefaultDestination(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")},
	}}
	pub := &recordingTopicPublisher{}

	if err := Run(context.Background(), src, PassthroughRouter{}, pub, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if !equalStrings(pub.topics, []string{""}) {
		t.Errorf("publish topics = %v, want [\"\"] (default Publish)", pub.topics)
	}
}

// A publisher without PublishTo still receives topic-routed events via Publish
// (the override is dropped, not the event).
func TestRunFallsBackToPublishWithoutTopicPublisher(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-1")},
	}}
	pub := &recordingPublisher{}

	if err := Run(context.Background(), src, topicRouter{topic: "bee/topic"}, pub, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if got := changeTypes(pub.published); !equalStrings(got, []string{"SM_UPDATED"}) {
		t.Errorf("published = %v, want [SM_UPDATED]", got)
	}
}

// recordingSpans captures the spans mirror.Run hands to a Recorder.
type recordingSpans struct {
	spans []measure.Span
}

func (r *recordingSpans) RecordSpan(s measure.Span) { r.spans = append(r.spans, s) }

// mirror.Run attributes publish and store spans to the commit that caused them:
// one publish span per routed event and one store span per item, both carrying
// the source name and the event's commit time as the harness join key.
func TestRunRecordsPublishAndStoreSpans(t *testing.T) {
	commit1 := time.Date(2026, 8, 14, 12, 0, 1, 0, time.UTC)
	commit2 := time.Date(2026, 8, 14, 12, 0, 2, 0, time.UTC)
	src := &scriptedSource{items: []StreamItem{
		{Event: stubEvent{changeType: "SM_CREATED", occurredAt: commit1}, Checkpoint: Checkpoint("cp-1"), CommitID: "10_1"},
		{Event: stubEvent{changeType: "SM_UPDATED", occurredAt: commit2}, Checkpoint: Checkpoint("cp-2"), CommitID: "10_2"},
	}}
	rec := &recordingSpans{}

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, &memStore{}, rec); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}

	if len(rec.spans) != 4 {
		t.Fatalf("recorded %d spans, want 4 (publish+store per event)", len(rec.spans))
	}
	// Sequence: publish(cp-1), store(cp-1), publish(cp-2), store(cp-2).
	pub1, store1, pub2, store2 := rec.spans[0], rec.spans[1], rec.spans[2], rec.spans[3]
	if pub1.Name != measure.SpanPublish || store1.Name != measure.SpanStore ||
		pub2.Name != measure.SpanPublish || store2.Name != measure.SpanStore {
		t.Errorf("span names = [%s %s %s %s], want [publish store publish store]",
			pub1.Name, store1.Name, pub2.Name, store2.Name)
	}
	for i, s := range rec.spans {
		if s.Source != "scripted" {
			t.Errorf("span %d source = %q, want %q", i, s.Source, "scripted")
		}
	}
	if pub1.CommitTime != commit1 || store1.CommitTime != commit1 ||
		pub2.CommitTime != commit2 || store2.CommitTime != commit2 {
		t.Errorf("commit times = [%v %v %v %v], want [c1 c1 c2 c2]",
			pub1.CommitTime, store1.CommitTime, pub2.CommitTime, store2.CommitTime)
	}
	// The pipeline must carry the source's commit id so the harness can join
	// publish/store spans to the same commit as receive/reconstruct/handoff.
	if pub1.CommitID != "10_1" || store1.CommitID != "10_1" ||
		pub2.CommitID != "10_2" || store2.CommitID != "10_2" {
		t.Errorf("commit ids = [%q %q %q %q], want [10_1 10_1 10_2 10_2]",
			pub1.CommitID, store1.CommitID, pub2.CommitID, store2.CommitID)
	}
	for _, s := range rec.spans {
		if d := s.Duration(); d < 0 {
			t.Errorf("span %s has negative duration %v", s.Name, d)
		}
	}
}

// The pipeline hands each item's commit id to the publisher unchanged, so the
// wire payload carries the same correlation identifier the source derived.
func TestRunForwardsCommitIDToPublisher(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{
		{Event: ev("SM_CREATED"), Checkpoint: Checkpoint("cp-1"), CommitID: "1700000000_1"},
		{Event: ev("SM_UPDATED"), Checkpoint: Checkpoint("cp-2"), CommitID: "16B374D848"},
	}}
	pub := &recordingPublisher{}

	if err := Run(context.Background(), src, PassthroughRouter{}, pub, &memStore{}, nil); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}
	if !equalStrings(pub.commitIDs, []string{"1700000000_1", "16B374D848"}) {
		t.Errorf("publish commit ids = %v, want [1700000000_1 16B374D848]", pub.commitIDs)
	}
}

// A checkpoint-only item (no event) still advances the checkpoint, so it gets a
// store span — but no publish span and no commit time, since there is no event
// to join the harness against.
func TestRunRecordsStoreButNoPublishForCheckpointOnly(t *testing.T) {
	commit := time.Date(2026, 8, 14, 12, 0, 3, 0, time.UTC)
	src := &scriptedSource{items: []StreamItem{
		{Event: stubEvent{changeType: "SM_CREATED", occurredAt: commit}, Checkpoint: Checkpoint("cp-1")},
		{Checkpoint: Checkpoint("cp-2"), CheckpointOnly: true},
	}}
	rec := &recordingSpans{}

	if err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{}, &memStore{}, rec); !errors.Is(err, ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated", err)
	}

	if len(rec.spans) != 3 {
		t.Fatalf("recorded %d spans, want 3 (publish+store + store-only)", len(rec.spans))
	}
	last := rec.spans[2]
	if last.Name != measure.SpanStore {
		t.Errorf("last span = %q, want store (checkpoint-only items publish nothing)", last.Name)
	}
	if !last.CommitTime.IsZero() {
		t.Errorf("checkpoint-only store span commit time = %v, want zero", last.CommitTime)
	}
}
