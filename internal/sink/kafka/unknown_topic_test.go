package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// lateTopicWriter answers "Unknown Topic Or Partition" for the first unknown
// calls, as a broker does whose metadata has not caught up with a topic just
// created, and then accepts the write.
type lateTopicWriter struct {
	fakeWriter
	unknown int
	calls   int
}

func (w *lateTopicWriter) WriteMessages(ctx context.Context, msgs ...kafkago.Message) error {
	w.calls++
	if w.calls <= w.unknown {
		return kafkago.UnknownTopicOrPartition
	}
	return w.fakeWriter.WriteMessages(ctx, msgs...)
}

// The first Store after a topic is created must not fail while a broker still
// reports the topic unknown: kafka-go does not retry that answer, and in the
// bridge a failed first Store ends the pipeline; the restart then finds no
// checkpoint and starts live.
func TestStoreRetriesUnknownTopic(t *testing.T) {
	w := &lateTopicWriter{unknown: 2}
	s := testCheckpointStore(w, &fakeRecordReader{})
	if err := s.Store(context.Background(), mirror.Checkpoint("cp")); err != nil {
		t.Fatalf("Store = %v, want nil once the topic is known", err)
	}
	if w.calls != 3 || len(w.msgs) != 1 {
		t.Errorf("calls = %d, written = %d, want 3 calls and 1 message", w.calls, len(w.msgs))
	}
}

func TestPublishRetriesUnknownTopic(t *testing.T) {
	w := &lateTopicWriter{unknown: 2}
	p := testPublisher(w)
	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{}); err != nil {
		t.Fatalf("Publish = %v, want nil once the topic is known", err)
	}
	if len(w.msgs) != 1 {
		t.Errorf("written = %d, want 1", len(w.msgs))
	}
}

// Other errors keep their old behaviour: the writer has already applied its
// own retries, so writeMessages returns at once.
func TestWriteMessagesDoesNotRetryOtherErrors(t *testing.T) {
	w := &fakeWriter{err: kafkago.TopicAuthorizationFailed}
	start := time.Now()
	err := writeMessages(context.Background(), w, kafkago.Message{})
	if !errors.Is(err, kafkago.TopicAuthorizationFailed) {
		t.Fatalf("err = %v, want TopicAuthorizationFailed", err)
	}
	if d := time.Since(start); d > 40*time.Millisecond {
		t.Errorf("returned after %v, want at once", d)
	}
}

// A topic that stays unknown fails the write once ctx ends, with the
// writer's error, not a bare context error.
func TestWriteMessagesStopsOnContext(t *testing.T) {
	w := &lateTopicWriter{unknown: 1 << 30}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := writeMessages(ctx, w, kafkago.Message{})
	if !errors.Is(err, kafkago.UnknownTopicOrPartition) {
		t.Fatalf("err = %v, want UnknownTopicOrPartition", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("returned after %v, want soon after ctx ended", d)
	}
	if w.calls < 2 {
		t.Errorf("calls = %d, want retries before ctx ended", w.calls)
	}
}
