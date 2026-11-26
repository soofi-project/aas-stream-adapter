package eventing_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/eventing"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// stubEvent is a minimal event.Event for driving the eventing loop.
type stubEvent struct {
	changeType string
}

func (e stubEvent) ChangeType() string    { return e.changeType }
func (e stubEvent) OccurredAt() time.Time { return time.Unix(0, 0) }

// scriptedSource emits a fixed sequence of StreamItems, then closes the channel.
// It records the checkpoint it was resumed from and can fail Start.
type scriptedSource struct {
	items    []mirror.StreamItem
	from     mirror.Checkpoint
	startErr error
}

func (s *scriptedSource) Name() string { return "scripted" }

func (s *scriptedSource) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	s.from = from
	if s.startErr != nil {
		return nil, s.startErr
	}
	ch := make(chan mirror.StreamItem, len(s.items))
	for _, it := range s.items {
		ch <- it
	}
	close(ch)
	return ch, nil
}

// fakePublisher records published events; it returns an error for events whose
// ChangeType is in failOn.
type fakePublisher struct {
	published []string
	failOn    map[string]bool
}

var errPublish = errors.New("publish failed")

func (p *fakePublisher) Name() string { return "fake" }

func (p *fakePublisher) Publish(ctx context.Context, ev event.Event, _ event.Envelope) error {
	// A real publisher returns the context error on a cancelled context.
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.failOn[ev.ChangeType()] {
		return errPublish
	}
	p.published = append(p.published, ev.ChangeType())
	return nil
}

func (p *fakePublisher) Close() error { return nil }

func item(name string) mirror.StreamItem {
	return mirror.StreamItem{Event: stubEvent{changeType: name}, Checkpoint: mirror.Checkpoint(name)}
}

func TestRunPublishesAllEventsAtLiveTail(t *testing.T) {
	src := &scriptedSource{items: []mirror.StreamItem{
		item("AAS_CREATED"), item("AAS_UPDATED"), item("AAS_DELETED"),
	}}
	pub := &fakePublisher{}

	if err := eventing.Run(context.Background(), src, pub, nil, nil); !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated (script exhausted, channel closed without ctx cancellation)", err)
	}
	want := []string{"AAS_CREATED", "AAS_UPDATED", "AAS_DELETED"}
	if len(pub.published) != len(want) {
		t.Fatalf("published %v, want %v", pub.published, want)
	}
	for i := range want {
		if pub.published[i] != want[i] {
			t.Errorf("published[%d] = %q, want %q", i, pub.published[i], want[i])
		}
	}
	// Eventing has no checkpoint: the source must be started at the live tail.
	if src.from != nil {
		t.Errorf("source resumed from %v, want nil (live tail, no checkpoint)", src.from)
	}
}

func TestRunDropsFailedEventAndContinues(t *testing.T) {
	src := &scriptedSource{items: []mirror.StreamItem{
		item("AAS_CREATED"), item("AAS_UPDATED"), item("AAS_DELETED"),
	}}
	pub := &fakePublisher{failOn: map[string]bool{"AAS_UPDATED": true}}

	// A publish failure must not halt the loop (fire-and-forget): the failure
	// itself is not fatal, and the surrounding events are still delivered.
	if err := eventing.Run(context.Background(), src, pub, nil, nil); !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Fatalf("Run error = %v, want ErrSourceTerminated (failed publish is dropped, not fatal, but the script still exhausts)", err)
	}
	want := []string{"AAS_CREATED", "AAS_DELETED"}
	if len(pub.published) != len(want) {
		t.Fatalf("published %v, want %v (failed event dropped)", pub.published, want)
	}
	for i := range want {
		if pub.published[i] != want[i] {
			t.Errorf("published[%d] = %q, want %q", i, pub.published[i], want[i])
		}
	}
}

func TestRunReturnsStartError(t *testing.T) {
	wantErr := errors.New("source unavailable")
	src := &scriptedSource{startErr: wantErr}

	err := eventing.Run(context.Background(), src, &fakePublisher{}, nil, nil)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run error = %v, want it to wrap %v", err, wantErr)
	}
}

func TestRunReturnsNilOnCancel(t *testing.T) {
	src := &scriptedSource{} // empty stream, closes immediately
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := eventing.Run(ctx, src, &fakePublisher{}, nil, nil); err != nil {
		t.Errorf("Run error = %v, want nil (cancellation is a clean shutdown)", err)
	}
}

func TestRunStopsQuietlyOnCancelMidStream(t *testing.T) {
	src := &scriptedSource{items: []mirror.StreamItem{item("AAS_CREATED"), item("AAS_UPDATED")}}
	pub := &fakePublisher{} // returns context.Canceled once ctx is cancelled
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// On a cancelled context the publish error is the context error, which must
	// be treated as shutdown (break), not a fire-and-forget drop, and the
	// overall cancellation is a clean shutdown (nil), not a fatal error.
	if err := eventing.Run(ctx, src, pub, nil, nil); err != nil {
		t.Fatalf("Run error = %v, want nil (cancellation is a clean shutdown)", err)
	}
	if len(pub.published) != 0 {
		t.Errorf("published %v, want none (cancelled before delivery)", pub.published)
	}
}

func TestRunReturnsErrSourceTerminatedWhenStreamEndsUnexpectedly(t *testing.T) {
	src := &scriptedSource{items: []mirror.StreamItem{item("AAS_CREATED")}}
	err := eventing.Run(context.Background(), src, &fakePublisher{}, nil, nil)
	if !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Errorf("Run error = %v, want ErrSourceTerminated (channel closed without ctx cancellation)", err)
	}
}

// confirmingSource is a scriptedSource that also implements
// mirror.CheckpointConfirmer.
type confirmingSource struct {
	scriptedSource
	confirmed []string
}

func (s *confirmingSource) ConfirmCheckpoint(cp mirror.Checkpoint) {
	s.confirmed = append(s.confirmed, string(cp))
}

var _ mirror.CheckpointConfirmer = (*confirmingSource)(nil)

// Fire-and-forget has no durable position, but a source that gates state on the
// confirmation still has to hear it — including for an event this loop dropped,
// since a drop is as final here as a publish. Staying silent would leave such a
// source holding that state, and its log, indefinitely.
func TestRunConfirmsEveryItemIncludingDroppedOnes(t *testing.T) {
	src := &confirmingSource{scriptedSource: scriptedSource{items: []mirror.StreamItem{
		{Event: stubEvent{changeType: "SM_CREATED"}, Checkpoint: mirror.Checkpoint("cp-1")},
		{Event: stubEvent{changeType: "SM_UPDATED"}, Checkpoint: mirror.Checkpoint("cp-2")},
	}}}
	pub := &fakePublisher{failOn: map[string]bool{"SM_UPDATED": true}}

	if err := eventing.Run(context.Background(), src, pub, slog.New(slog.NewTextHandler(io.Discard, nil)), nil); !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Fatalf("Run: %v, want ErrSourceTerminated", err)
	}
	if len(src.confirmed) != 2 || src.confirmed[0] != "cp-1" || src.confirmed[1] != "cp-2" {
		t.Errorf("confirmed = %v, want [cp-1 cp-2]", src.confirmed)
	}
}

// recordingSpans collects spans for asserting the measurement seam.
type recordingSpans struct {
	spans []measure.Span
}

func (r *recordingSpans) RecordSpan(s measure.Span) {
	r.spans = append(r.spans, s)
}

// A checkpoint-only item must not reach the publisher (there is no event to
// push, and publishing the zero event would spam the REST subscriber), but its
// checkpoint still advances a confirming source.
func TestRunSkipsCheckpointOnlyItems(t *testing.T) {
	src := &confirmingSource{scriptedSource: scriptedSource{items: []mirror.StreamItem{
		{Event: stubEvent{changeType: "SM_CREATED"}, Checkpoint: mirror.Checkpoint("cp-1")},
		{Checkpoint: mirror.Checkpoint("cp-2"), CheckpointOnly: true},
		{Event: stubEvent{changeType: "SM_UPDATED"}, Checkpoint: mirror.Checkpoint("cp-3")},
	}}}
	pub := &fakePublisher{}

	if err := eventing.Run(context.Background(), src, pub, nil, nil); !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Fatalf("Run: %v, want ErrSourceTerminated", err)
	}
	if len(pub.published) != 2 || pub.published[0] != "SM_CREATED" || pub.published[1] != "SM_UPDATED" {
		t.Errorf("published = %v, want [SM_CREATED SM_UPDATED] (checkpoint-only item skipped)", pub.published)
	}
	if len(src.confirmed) != 3 || src.confirmed[2] != "cp-3" {
		t.Errorf("confirmed = %v, want [cp-1 cp-2 cp-3] (checkpoint-only item still confirmed)", src.confirmed)
	}
}

// A failed publish records no span — the span would measure the publisher's
// retry sleep, not the round trip. Successful publishes each record one.
func TestRunRecordsPublishSpanOnlyOnSuccess(t *testing.T) {
	src := &scriptedSource{items: []mirror.StreamItem{
		item("AAS_CREATED"), item("AAS_UPDATED"),
	}}
	pub := &fakePublisher{failOn: map[string]bool{"AAS_UPDATED": true}}
	spans := &recordingSpans{}

	if err := eventing.Run(context.Background(), src, pub, nil, spans); !errors.Is(err, mirror.ErrSourceTerminated) {
		t.Fatalf("Run: %v, want ErrSourceTerminated", err)
	}
	if len(spans.spans) != 1 {
		t.Fatalf("recorded %d publish spans, want 1 (failed publish must not record)", len(spans.spans))
	}
	if spans.spans[0].Name != measure.SpanPublish {
		t.Errorf("span name = %q, want %q", spans.spans[0].Name, measure.SpanPublish)
	}
	if spans.spans[0].Source != "scripted" {
		t.Errorf("span source = %q, want %q", spans.spans[0].Source, "scripted")
	}
}
