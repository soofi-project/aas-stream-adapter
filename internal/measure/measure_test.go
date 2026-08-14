package measure

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// DiscardRecorder must be a no-op: it is the default recorder every unconfigured
// pipeline threads through, so it has to cost nothing observable.
func TestDiscardRecorderDropsSpans(t *testing.T) {
	DiscardRecorder{}.RecordSpan(Span{Name: SpanPublish})
}

// LogRecorder must emit one JSON log line carrying the span name, source,
// commit time (RFC3339Nano, the harness join key) and a positive duration.
func TestLogRecorderEmitsParseableLine(t *testing.T) {
	var buf bytes.Buffer
	r := NewLogRecorder(slog.New(slog.NewJSONHandler(&buf, nil)))

	commit := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	begin := commit.Add(10 * time.Millisecond)
	end := commit.Add(25 * time.Millisecond)
	r.RecordSpan(Span{
		Name:       SpanPublish,
		Source:     "mongodb-submodel-repo",
		CommitTime: commit,
		Begin:      begin,
		End:        end,
	})

	var m map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &m); err != nil {
		t.Fatalf("LogRecorder output is not a JSON object: %v\n%s", err, buf.String())
	}
	if m["msg"] != "event span" {
		t.Errorf(`msg = %v, want "event span"`, m["msg"])
	}
	if m["span"] != string(SpanPublish) {
		t.Errorf("span = %v, want %q", m["span"], SpanPublish)
	}
	if m["source"] != "mongodb-submodel-repo" {
		t.Errorf("source = %v, want %q", m["source"], "mongodb-submodel-repo")
	}
	if m["commit_time"] != commit.Format(time.RFC3339Nano) {
		t.Errorf("commit_time = %v, want %q (RFC3339Nano)", m["commit_time"], commit.Format(time.RFC3339Nano))
	}
	if got := m["duration_ms"]; got != float64(15) {
		t.Errorf("duration_ms = %v, want 15", got)
	}
}

// A nil log must not panic: the recorder falls back to the default logger.
func TestLogRecorderNilLogFallsBack(t *testing.T) {
	NewLogRecorder(nil).RecordSpan(Span{Name: SpanStore})
}

func TestSpanDuration(t *testing.T) {
	begin := time.Now()
	end := begin.Add(7 * time.Millisecond)
	if d := (Span{Begin: begin, End: end}).Duration(); d != 7*time.Millisecond {
		t.Errorf("Duration = %v, want 7ms", d)
	}
}

func TestSpanNamesAreStable(t *testing.T) {
	want := []string{"receive", "reconstruct", "handoff", "publish", "store"}
	got := []string{string(SpanReceive), string(SpanReconstruct), string(SpanHandoff), string(SpanPublish), string(SpanStore)}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("span %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// LogRecorder emits the duration in milliseconds even for sub-millisecond
// spans, so the harness can compare across orders of magnitude.
func TestLogRecorderSubMillisecondDuration(t *testing.T) {
	var buf bytes.Buffer
	r := NewLogRecorder(slog.New(slog.NewJSONHandler(&buf, nil)))
	now := time.Now()
	r.RecordSpan(Span{Name: SpanReceive, Source: "pg", CommitTime: now, Begin: now, End: now})

	if s := buf.String(); !strings.Contains(s, `"duration_ms":0`) {
		t.Errorf("duration_ms should be 0 for a zero-length span, got %s", s)
	}
}

// blockingRecorder blocks in RecordSpan until it is released. It stands in for
// the real cost the async wrapper exists to keep off the pipeline: a slog
// handler writing through a container log driver.
type blockingRecorder struct {
	release chan struct{}
	got     chan Span
}

func newBlockingRecorder(capacity int) *blockingRecorder {
	return &blockingRecorder{release: make(chan struct{}), got: make(chan Span, capacity)}
}

func (b *blockingRecorder) RecordSpan(s Span) {
	<-b.release
	b.got <- s
}

// The point of AsyncRecorder: RecordSpan must return while the underlying
// writer is still blocked. If it did not, the write would sit inside the
// sequential pipeline and inflate the latency the spans are meant to attribute
// — measured at two orders of magnitude on PostgreSQL, which is why this is a
// test and not a comment.
func TestAsyncRecorderDoesNotBlockTheCaller(t *testing.T) {
	inner := newBlockingRecorder(4)
	r := NewAsyncRecorder(inner, 8, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 4 {
			r.RecordSpan(Span{Name: SpanPublish})
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RecordSpan blocked on the writer; the write is back inside the pipeline")
	}

	close(inner.release)
	r.Close()
	if got := len(inner.got); got != 4 {
		t.Errorf("writer received %d spans, want 4 — Close must drain the queue", got)
	}
}

// A full buffer must drop rather than block, and must say how much it dropped:
// a silent drop would show up as a phase with fewer samples, which reads like a
// measurement rather than a loss.
func TestAsyncRecorderDropsWhenFullAndCountsIt(t *testing.T) {
	inner := newBlockingRecorder(64)
	var logs bytes.Buffer
	r := NewAsyncRecorder(inner, 2, slog.New(slog.NewJSONHandler(&logs, nil)))

	// The writer is blocked, so at most the buffer (plus the one span the
	// writer already pulled) can be accepted; the rest must be dropped.
	for range 50 {
		r.RecordSpan(Span{Name: SpanStore})
	}
	if d := r.Dropped(); d == 0 {
		t.Fatal("Dropped() = 0 although the writer was blocked and the buffer is 2")
	}

	close(inner.release)
	r.Close()
	if !strings.Contains(logs.String(), "dropped") {
		t.Errorf("no drop report in the log, so a lossy run would look like a thin one:\n%s", logs.String())
	}
}

// Close must be safe on a recorder that never saw a span.
func TestAsyncRecorderCloseWithoutSpans(t *testing.T) {
	r := NewAsyncRecorder(DiscardRecorder{}, 4, slog.Default())
	r.Close()
	if r.Dropped() != 0 {
		t.Errorf("Dropped() = %d on an unused recorder, want 0", r.Dropped())
	}
}
