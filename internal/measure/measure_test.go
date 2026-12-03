package measure

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"sync"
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

// A source goroutine can outlive the recorder: on the error exit path the
// wiring unwinds while the source is still mid-iteration. Recording then must
// count a drop, not panic — an optional diagnostic taking the process down
// would be a worse failure than the missing measurement.
func TestAsyncRecorderRecordAfterCloseDropsInsteadOfPanicking(t *testing.T) {
	r := NewAsyncRecorder(DiscardRecorder{}, 4, slog.Default())
	r.Close()

	before := r.Dropped()
	for range 3 {
		r.RecordSpan(Span{Name: SpanPublish}) // must not panic
	}
	if got := r.Dropped() - before; got != 3 {
		t.Errorf("post-Close spans counted as dropped = %d, want 3", got)
	}
}

// Close must not truncate the tail: the spans of a run's last events are
// already queued when it is called, and losing them would shorten every
// decomposition at the end.
func TestAsyncRecorderCloseDrainsTheQueue(t *testing.T) {
	c := &countingRecorder{}
	r := NewAsyncRecorder(c, 64, slog.Default())
	for range 20 {
		r.RecordSpan(Span{Name: SpanPublish})
	}
	r.Close()

	if r.Dropped() != 0 {
		t.Fatalf("Dropped() = %d although the buffer was ample", r.Dropped())
	}
	if got := c.count(); got != 20 {
		t.Errorf("wrote %d spans, want all 20 — Close truncated the queue", got)
	}
}

type countingRecorder struct {
	mu sync.Mutex
	n  int
}

func (c *countingRecorder) RecordSpan(Span) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
}

func (c *countingRecorder) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// spanLine renders s through a LogRecorder on a JSON handler without the
// time attribute, so the line is comparable byte for byte.
func spanLine(t *testing.T, s Span) string {
	t.Helper()
	var buf bytes.Buffer
	h := slog.NewJSONHandler(&buf, &slog.HandlerOptions{ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
		if len(groups) == 0 && a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}})
	NewLogRecorder(slog.New(h)).RecordSpan(s)
	return strings.TrimSpace(buf.String())
}

// Without a sink the line is the one the ordering harness has always parsed,
// byte for byte; with a sink map the sink is appended as the last attribute.
func TestLogRecorderSinkAttributeOnlyWhenSet(t *testing.T) {
	commit := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	s := Span{
		Name:       SpanPublish,
		Source:     "mongodb-submodel-repo",
		CommitTime: commit,
		CommitID:   "7",
		Begin:      commit.Add(10 * time.Millisecond),
		End:        commit.Add(25 * time.Millisecond),
	}
	const pinned = `{"level":"INFO","msg":"event span","span":"publish","source":"mongodb-submodel-repo","commit_time":"2026-08-14T12:00:00Z","commit_id":"7","duration_ms":15}`
	if got := spanLine(t, s); got != pinned {
		t.Errorf("single-sink line changed:\n got %s\nwant %s", got, pinned)
	}
	s.Sink = "plant-kafka"
	want := strings.TrimSuffix(pinned, "}") + `,"sink":"plant-kafka"}`
	if got := spanLine(t, s); got != want {
		t.Errorf("sink-map line:\n got %s\nwant %s", got, want)
	}
}

// The first drop is reported while the process still runs (#294): the
// ordering harness reads the log during the run, so a report that waits for
// 100 drops or for Close would leave a run with a few lost spans looking
// complete, and a lost span counts as zero time in the decomposition.
func TestAsyncRecorderReportsFirstDropWhileRunning(t *testing.T) {
	inner := newBlockingRecorder(64)
	var logs syncBuffer
	r := NewAsyncRecorder(inner, 2, slog.New(slog.NewJSONHandler(&logs, nil)))
	defer r.Close()

	for range 5 {
		r.RecordSpan(Span{Name: SpanStore})
	}
	if r.Dropped() == 0 || r.Dropped() >= dropReportEvery {
		t.Fatalf("Dropped() = %d, want between 1 and %d for this test", r.Dropped(), dropReportEvery-1)
	}
	close(inner.release)

	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(logs.String(), "event span buffer full") {
		if time.Now().After(deadline) {
			t.Fatalf("no drop report before Close after %d drops:\n%s", r.Dropped(), logs.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// syncBuffer is a bytes.Buffer safe for the writer goroutine and the test.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Drops after the first report are reported within dropReportInterval even
// when fewer than dropReportEvery follow (#294 review): a later cell with a
// few drops must not read as clean.
func TestAsyncRecorderReportsLaterFewDrops(t *testing.T) {
	inner := newBlockingRecorder(64)
	var logs syncBuffer
	r := NewAsyncRecorder(inner, 1, slog.New(slog.NewJSONHandler(&logs, nil)))
	defer r.Close()
	for range 3 {
		r.RecordSpan(Span{Name: SpanStore})
	}
	first := r.Dropped()
	close(inner.release)
	waitFor := func(want string) {
		t.Helper()
		deadline := time.Now().Add(3 * dropReportInterval)
		for !strings.Contains(logs.String(), want) {
			if time.Now().After(deadline) {
				t.Fatalf("no report with %s:\n%s", want, logs.String())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitFor(`"dropped":` + strconv.FormatInt(first, 10))

	// Fill the buffer again behind a writer that keeps up, so drops need a
	// burst: record faster than one buffered slot can drain.
	r.dropped.Add(2) // two further drops, as a full buffer would count them
	waitFor(`"dropped":` + strconv.FormatInt(first+2, 10))
}
