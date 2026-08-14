// Package measure provides the pipeline's timing facility: named spans that
// record where the latency of one observed change goes, end to end.
//
// The adapter deliberately has no metrics or tracing dependency; this package
// is the "cheap to carry" instrumentation the pipeline-ordering story needs. A
// Recorder is a seam threaded through the sources and mirror.Run exactly like
// the Logger: a nil Recorder (the default, see wiring.NewSpanRecorder) costs
// nothing and keeps the hot path byte-for-byte identical — the sources and
// pipelines guard on the nil and skip every timestamp/decode — while
// LogRecorder emits one structured log line per span (JSON on stderr) that the
// ordering harness parses and joins to its ground truth by commit time.
//
// Spans carry CommitTime — the database's own commit instant of the change
// (MongoDB oplog wall time, PostgreSQL pgoutput commit time) — precisely so the
// harness can attribute them to the commits its independent ground-truth reader
// recorded. That join is what turns a histogram into an answer to "where does a
// single event's latency go": it pairs each span with the commit that caused
// it, not with an average over unrelated events.
package measure

import (
	"log/slog"
	"time"
)

// SpanName identifies one phase of a change's journey through the pipeline.
type SpanName string

const (
	// SpanReceive is the time from the source pulling a change from the
	// database log (change stream / WAL) until reconstruction of its events
	// starts. In the current sources the two are back-to-back, so this span
	// is expected to be near zero — the finding, not the anomaly: the wait
	// between commit and processing happens upstream, in the log the source
	// pulls from, and shows up in SpanHandoff instead.
	SpanReceive SpanName = "receive"
	// SpanReconstruct is the read-back and assembly of a change into one or
	// more events.
	SpanReconstruct SpanName = "reconstruct"
	// SpanHandoff is the time a source spent blocked handing its built items
	// to the pipeline (the item channel is unbuffered). It is the source-side
	// queue depth: every millisecond here is the pipeline draining an earlier
	// change, so it is the quantity that distinguishes a single session from
	// a burst.
	SpanHandoff SpanName = "handoff"
	// SpanPublish is the synchronous broker round-trip of one outgoing event.
	SpanPublish SpanName = "publish"
	// SpanStore is the synchronous checkpoint-store round-trip that follows a
	// successful publish.
	SpanStore SpanName = "store"
)

// Span is one completed phase of one change's journey.
type Span struct {
	// Name identifies the phase.
	Name SpanName
	// Source is the SourceAdapter.Name() the span originated from (e.g.
	// "mongodb-submodel-repo").
	Source string
	// CommitTime is the database's own commit instant of the change this span
	// belongs to. It is the join key the ordering harness uses to attribute
	// spans to its ground-truth commits. Zero when the change carried no
	// commit time (checkpoint-only items have no event).
	CommitTime time.Time
	// CommitID is the change's unique identifier in the database log, when the
	// backend has one (MongoDB's oplog clusterTime, unique per change). It
	// joins as exactly as CommitTime does — both sides read it off the same log
	// — and where a clock resolution would merge two commits in the same
	// instant, the ID still separates them (MongoDB's wall time is
	// millisecond-grained; at sweep concurrency two commits in one
	// millisecond are routine). Empty on backends without one (PostgreSQL),
	// which fall back to CommitTime.
	CommitID string
	// Begin and End bound the phase on the host clock.
	Begin time.Time
	End   time.Time
}

// Duration returns the span's elapsed time.
func (s Span) Duration() time.Duration { return s.End.Sub(s.Begin) }

// Recorder receives completed spans. Implementations must be safe for
// concurrent use: sources record from their own goroutine while mirror.Run
// records from the pipeline goroutine.
type Recorder interface {
	RecordSpan(Span)
}

// DiscardRecorder drops every span. It is the explicit no-op for callers that
// want a non-nil recorder without logging; the composition roots use nil
// instead (see wiring.NewSpanRecorder), so the hot path skips the guarded
// timestamp/decode work entirely rather than paying even a method call.
type DiscardRecorder struct{}

// RecordSpan implements Recorder.
func (DiscardRecorder) RecordSpan(Span) {}

// LogRecorder emits one structured slog line per span (level Info, so it is
// visible at the default log level when enabled; the flag gates it, not the
// level). The ordering harness runs the adapter with EVENT_METRICS=log and
// parses these lines off its stderr.
type LogRecorder struct {
	log *slog.Logger
}

// NewLogRecorder returns a LogRecorder writing structured spans to log. A nil
// log falls back to slog.Default().
func NewLogRecorder(log *slog.Logger) *LogRecorder {
	if log == nil {
		log = slog.Default()
	}
	return &LogRecorder{log: log}
}

// RecordSpan implements Recorder.
func (r *LogRecorder) RecordSpan(s Span) {
	r.log.Info("event span",
		"span", string(s.Name),
		"source", s.Source,
		"commit_time", s.CommitTime.Format(time.RFC3339Nano),
		"commit_id", s.CommitID,
		"duration_ms", s.Duration().Seconds()*1000,
	)
}
