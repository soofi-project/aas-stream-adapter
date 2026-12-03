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
	"sync"
	"sync/atomic"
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

	// The PostgreSQL replica's phases. A commit's events are derived inside
	// the replica transaction that applies the commit, so the old
	// reconstruct span (a read-back of the primary) is split into what the
	// replica pays for correctness:

	// SpanApply is the generic apply of one commit's WAL rows into the
	// replica, including the identity resolution against the pre-apply state
	// that precedes it.
	SpanApply SpanName = "apply"
	// SpanOutboxCommit is writing the derived events into the outbox and
	// committing the replica transaction (the fsync is here).
	SpanOutboxCommit SpanName = "outbox_commit"
	// SpanDrain is the time from the replica commit until the drain hands
	// the commit's first event to the pipeline: the outbox's own queueing.
	SpanDrain SpanName = "drain"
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
	// CommitID identifies the change's commit in the database log (MongoDB's
	// oplog clusterTime, PostgreSQL's commit LSN, unique per commit). It joins
	// as exactly as CommitTime does — both sides read it off the same log — and
	// where a clock resolution would merge two commits in the same instant, the
	// ID still separates them (MongoDB's wall time is millisecond-grained; at
	// sweep concurrency two commits in one millisecond are routine). The same
	// identifier travels on the wire payload as commitId. Empty only on inbound
	// paths (Kafka/NATS), where there is no database commit to identify; spans
	// there fall back to CommitTime.
	CommitID string
	// Begin and End bound the phase on the host clock.
	Begin time.Time
	End   time.Time
	// Sink names the sink of a publish span when cmd/bridge runs a sink map
	// (SINKS_FILE). Empty with a single sink, and the log line then carries
	// no sink attribute.
	Sink string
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

// LogRecorder emits one structured slog line per span at level Info, so it is
// visible at the default log level once EVENT_METRICS=log selects it. The
// ordering harness runs the adapter that way and parses these lines off its
// stderr.
//
// The flag and the level both gate it, and the level is the one that bites:
// under LOG_LEVEL=warn the spans are recorded and then swallowed by the
// handler, and the harness reports the run as "nothing collected" although it
// was configured correctly. A measurement run therefore needs the default log
// level as much as it needs the flag.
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
//
// The sink attribute is appended only when Span.Sink is set, so a single-sink
// run logs exactly the line it logged before sink maps existed.
func (r *LogRecorder) RecordSpan(s Span) {
	args := []any{
		"span", string(s.Name),
		"source", s.Source,
		"commit_time", s.CommitTime.Format(time.RFC3339Nano),
		"commit_id", s.CommitID,
		"duration_ms", s.Duration().Seconds() * 1000,
	}
	if s.Sink != "" {
		args = append(args, "sink", s.Sink)
	}
	r.log.Info("event span", args...)
}

// DefaultBuffer is the span queue depth AsyncRecorder uses when none is given.
// One ordering cell produces five spans per commit on MongoDB and up to eight
// on the PostgreSQL replica (apply, reconstruct, outbox_commit and drain on
// top of the pipeline's); sixteen thousand slots absorb a whole cell's burst
// without the writer having to keep up instant by instant.
const DefaultBuffer = 16384

// AsyncRecorder decouples recording a span from writing it out.
//
// This is not an optimisation, it is a correctness requirement of the
// measurement. A recorder that writes synchronously puts its writer — for
// LogRecorder a slog handler, whose output in a container goes through the
// Docker log driver — inside the pipeline's own critical path, and the pipeline
// is strictly sequential (publish → store → confirm). The write then delays the
// next commit, so the instrumentation changes the very latency it is there to
// attribute. Measured on PostgreSQL, where the pipeline's baseline is ~1.5 ms,
// the synchronous LogRecorder moved the end-to-end p50 to 140–780 ms: two
// orders of magnitude, reproducible across every repeat.
//
// RecordSpan therefore only hands the span to a buffered channel and returns; a
// single writer goroutine does the writing. When the buffer is full the span is
// dropped rather than blocking the pipeline — blocking would reintroduce
// exactly the coupling this type exists to remove. Drops are counted and
// reported by the writer (see Dropped), so a measurement that lost spans says
// so instead of quietly reporting a thinner distribution.
type AsyncRecorder struct {
	inner   Recorder
	log     *slog.Logger
	spans   chan Span
	closing chan struct{}
	done    chan struct{}
	dropped atomic.Int64

	// mu makes "is this recorder closed" and "enqueue the span" atomic with
	// respect to Close: without it, RecordSpan's closing-check and its send
	// to spans are two separate steps, and a goroutine descheduled between
	// them can resume after Close has already drained the writer and
	// returned, enqueuing a span nothing will ever read or count as dropped.
	// Close sets closed under mu before signalling closing, so every
	// RecordSpan call either completes its send entirely before that point
	// (safe: the writer's drain still sees it) or observes closed and drops
	// without touching the channel — never both.
	mu     sync.Mutex
	closed bool
}

// NewAsyncRecorder wraps inner in a buffered writer goroutine. buffer is the
// queue depth; zero or less selects DefaultBuffer. log carries the drop
// reports (nil falls back to slog.Default). Close stops the writer.
func NewAsyncRecorder(inner Recorder, buffer int, log *slog.Logger) *AsyncRecorder {
	if buffer <= 0 {
		buffer = DefaultBuffer
	}
	if log == nil {
		log = slog.Default()
	}
	r := &AsyncRecorder{
		inner:   inner,
		log:     log,
		spans:   make(chan Span, buffer),
		closing: make(chan struct{}),
		done:    make(chan struct{}),
	}
	go r.write()
	return r
}

// RecordSpan implements Recorder. It never blocks: a full buffer drops the span
// and increments the drop count.
//
// A span offered after Close is dropped rather than written, and never panics.
// That is why Close signals through its own channel instead of closing this
// one: a producer that outlives the recorder is not hypothetical — on the error
// exit path the source goroutine can still be mid-iteration while the wiring
// unwinds, and a send on a closed channel is a hard panic, which is a
// spectacular way for an *optional diagnostic* to take down the process.
func (r *AsyncRecorder) RecordSpan(s Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		r.dropped.Add(1)
		return
	}
	select {
	case r.spans <- s:
	default:
		r.dropped.Add(1)
	}
}

// Dropped returns how many spans were discarded because the buffer was full.
// A non-zero count means the decomposition is drawn from an incomplete
// population.
func (r *AsyncRecorder) Dropped() int64 { return r.dropped.Load() }

// write drains the queue on its own goroutine. It reports drops as they
// accumulate rather than only at Close, because the ordering harness reads the
// log while the process is still running — a drop the harness never sees would
// look like a phase that simply had fewer samples, and the harness counts a
// commit's missing phase as zero time. The first drop is reported at once,
// later ones every dropReportEvery, and any increase not yet reported is
// reported within dropReportInterval, so a later cell with a few drops is not
// read as clean (#294).
func (r *AsyncRecorder) write() {
	defer close(r.done)
	var reported int64
	record := func(s Span) {
		r.inner.RecordSpan(s)
		if d := r.dropped.Load(); d > reported && (reported == 0 || d >= reported+dropReportEvery) {
			reported = d
			r.log.Warn("event span buffer full, spans dropped",
				"dropped", d, "buffer", cap(r.spans))
		}
	}
	tick := time.NewTicker(dropReportInterval)
	defer tick.Stop()
	for {
		select {
		case s := <-r.spans:
			record(s)
		case <-tick.C:
			if d := r.dropped.Load(); d > reported {
				reported = d
				r.log.Warn("event span buffer full, spans dropped",
					"dropped", d, "buffer", cap(r.spans))
			}
		case <-r.closing:
			// Drain what is already queued before leaving — the spans of the
			// last events are the ones a run ends on, and dropping them would
			// truncate every decomposition at the tail.
			for {
				select {
				case s := <-r.spans:
					record(s)
				default:
					return
				}
			}
		}
	}
}

// dropReportEvery is how many further drops it takes, after the first
// report, to log another one at once.
const dropReportEvery = 100

// dropReportInterval bounds how long an unreported increase of the drop count
// waits for its report.
const dropReportInterval = time.Second

// Close stops the writer and waits for the queued spans to be written. It is
// safe to call once. Spans offered afterwards are counted as dropped rather
// than written — a late producer is a lossy diagnostic, not a crash.
func (r *AsyncRecorder) Close() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	close(r.closing)
	<-r.done
	if d := r.dropped.Load(); d > 0 {
		r.log.Warn("event span recording finished with drops",
			"dropped", d, "buffer", cap(r.spans))
	}
}
