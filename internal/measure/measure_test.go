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
