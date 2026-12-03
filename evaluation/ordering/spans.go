package ordering

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/writepath"
)

// Phase names one span kind the adapter records, in the same vocabulary
// internal/measure emits (its SpanName constants). The evaluation module cannot
// import that package — it is a separate module and must stay a black-box
// consumer — so the names are matched textually. A drift between the two sets
// would surface here as orphan spans, which is the join reporting its own
// failure rather than hiding it.
type Phase string

const (
	// PhaseReceive is the adapter pulling a change from the database log until
	// reconstruction of its events starts. In the current sources the two are
	// back-to-back, so it is expected to be near zero: the wait between commit
	// and processing happens upstream, in the log the source pulls from, and
	// shows up in PhaseHandoff instead.
	PhaseReceive Phase = "receive"
	// PhaseReconstruct is the read-back and assembly of a change into events.
	PhaseReconstruct Phase = "reconstruct"
	// PhaseHandoff is the source blocked handing its built items to the
	// pipeline (the item channel is unbuffered). It is the source-side queue
	// depth: every millisecond here is the pipeline draining an earlier change.
	PhaseHandoff Phase = "handoff"
	// PhasePublish is the synchronous broker round-trip of one outgoing event.
	PhasePublish Phase = "publish"
	// PhaseStore is the synchronous checkpoint-store round-trip that follows a
	// successful publish.
	PhaseStore Phase = "store"

	// The PostgreSQL replica's phases. A commit's events are derived inside
	// the replica transaction that applies it, so the read-back of the
	// pre-replica adapter splits into what correctness costs:

	// PhaseApply is the generic apply of a commit's WAL rows into the
	// replica, with the identity resolution against the pre-apply state.
	PhaseApply Phase = "apply"
	// PhaseOutboxCommit is writing the derived events to the outbox and
	// committing the replica transaction (the replica's fsync).
	PhaseOutboxCommit Phase = "outbox_commit"
	// PhaseDrain is the replica commit until the drain hands the commit's
	// first event to the pipeline.
	PhaseDrain Phase = "drain"
)

// phaseOrder is the report order, which is also the order a change flows
// through the pipeline. MongoDB sources report receive, reconstruct and
// handoff; the PostgreSQL replica reports apply, reconstruct, outbox_commit and
// drain instead; both report publish and store.
var phaseOrder = []Phase{PhaseReceive, PhaseApply, PhaseReconstruct, PhaseOutboxCommit, PhaseDrain, PhaseHandoff, PhasePublish, PhaseStore}

func (p Phase) valid() bool {
	for _, known := range phaseOrder {
		if p == known {
			return true
		}
	}
	return false
}

// spanLog is one "event span" line the adapter logged (see
// internal/measure.LogRecorder). The fields mirror that line, not the internal
// Span struct: the ordering module must not depend on the adapter's packages.
type spanLog struct {
	Msg        string    `json:"msg"`
	Span       string    `json:"span"`
	Source     string    `json:"source"`
	CommitTime time.Time `json:"commit_time"`
	CommitID   string    `json:"commit_id"`
	DurationMS float64   `json:"duration_ms"`
}

func (s spanLog) phase() (Phase, bool) {
	p := Phase(s.Span)
	return p, p.valid()
}

// parseSpanLines parses the "event span" JSON lines out of a `docker logs`
// dump. Docker prefixes each line with an 8-byte log header that Go's JSON
// decoder cannot skip, so the parser locates the JSON object instead of
// assuming the line starts with it.
func parseSpanLines(data []byte) []spanLog {
	var out []spanLog
	for _, line := range bytes.Split(data, []byte("\n")) {
		start := bytes.IndexByte(line, '{')
		if start < 0 {
			continue
		}
		var s spanLog
		if err := json.Unmarshal(line[start:], &s); err != nil {
			continue
		}
		if s.Msg != "event span" {
			continue
		}
		if _, ok := s.phase(); !ok {
			continue
		}
		out = append(out, s)
	}
	return out
}

// SpanStats is one cell's decomposition of the adapter pipeline: for each
// commit, how its time split across the phases, joined by the database's own
// commit instant.
//
// The join is on the commit identity both sides read off the same log — the
// backend's unique commit id where it has one (MongoDB oplog clusterTime),
// otherwise the commit instant (PostgreSQL, whose microsecond resolution keeps
// that exact). The adapter logs one span set per commit (receive, reconstruct,
// handoff, then publish and store per outgoing event), so a multi-event commit
// contributes several publish/store samples to its sums.
//
// DuplicateCommits counts the ground-truth commits whose identity duplicated an
// earlier one. Under commit-instant keys this is a MongoDB-only concern — the
// wall time is millisecond-grained, and at sweep concurrency two commits in one
// millisecond are routine — and the count keeps the merge surfaced rather than
// silently shrinking the population.
//
// UnmatchedCommits and OrphanSpans carry the join's honesty: the former counts
// commits that produced no attributable span, the latter spans whose commit
// instant matched no ground-truth commit. Both must be near zero on a live
// run — a systematic mismatch would mean the two sides are not reading the
// same clock, and the whole decomposition would be void.
type SpanStats struct {
	// Collected is false when the adapter's log could not be read at all
	// (container missing, docker unavailable). The decomposition is then
	// unavailable, not empty — the distinction matters, and Err says why.
	Collected bool   `json:"collected"`
	Err       string `json:"error,omitempty"`
	// SpansDropped is how many spans the process's span buffer dropped during
	// the cell (measure.AsyncRecorder's "dropped" reports). Above zero the
	// decomposition is not recorded: a commit's missing phase would count as
	// zero time and lower its pipeline total (#294).
	SpansDropped int64 `json:"spans_dropped,omitempty"`
	// Commits is the number of ground-truth commits matched to at least one
	// span; UnmatchedCommits the rest.
	Commits          int `json:"commits"`
	UnmatchedCommits int `json:"unmatched_commits"`
	// DuplicateCommits counts ground-truth commits whose identity (see the type
	// doc: backend commit id, else commit instant) duplicated an earlier one,
	// collapsing them into one joined commit.
	DuplicateCommits int `json:"duplicate_commits"`
	// OrphanSpans counts spans whose commit instant matched no ground-truth
	// commit — commits outside the cell (seeding, other elements) or a join
	// drift.
	OrphanSpans int `json:"orphan_spans"`
	// UnkeyableCommits counts ground-truth entries that carry neither a backend
	// commit id nor a commit instant, so nothing can be joined to them. They
	// never enter the population, which means they cannot surface as
	// UnmatchedCommits either — hence their own counter. Every other way this
	// join loses an entry is counted; this one would otherwise be the silent
	// exception, and a reader comparing the report's commit count against the
	// cell's op count would have no way to account for the difference.
	UnkeyableCommits int `json:"unkeyable_commits"`
	// Phases carries one entry per phase that produced at least one sample.
	Phases map[Phase]PhaseStats `json:"phases"`
	// Pipeline is the distribution of the *whole* in-adapter time per commit —
	// the sum of that commit's phases, which are sequential for a single commit
	// (received, reconstructed, handed over, published, stored).
	//
	// It exists to be held against the end-to-end latency of the same cell. The
	// spans cover only what happens once the adapter has the log record; the
	// wait before that is upstream and invisible here. Reporting the pipeline
	// total makes the size of that remainder visible instead of leaving a
	// reader to assume the phases add up to the latency they were shown. A
	// decomposition covering 1% of the measured latency is a finding, and it
	// should not take arithmetic on the reader's part to notice it.
	Pipeline PipelineStats `json:"pipeline"`
}

// PipelineStats is the per-commit total of all phases.
type PipelineStats struct {
	P50 time.Duration `json:"-"`
	P95 time.Duration `json:"-"`
	P99 time.Duration `json:"-"`
	// The same in milliseconds, which is what the result files carry.
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
}

// MarshalJSON mirrors the durations into the millisecond fields.
func (p PipelineStats) MarshalJSON() ([]byte, error) {
	type alias PipelineStats
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	p.P50Ms, p.P95Ms, p.P99Ms = ms(p.P50), ms(p.P95), ms(p.P99)
	return json.Marshal(alias(p))
}

// UnmarshalJSON restores the durations from the milliseconds on the wire.
func (p *PipelineStats) UnmarshalJSON(data []byte) error {
	type alias PipelineStats
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*p = PipelineStats(a)
	ms := func(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }
	p.P50, p.P95, p.P99 = ms(a.P50Ms), ms(a.P95Ms), ms(a.P99Ms)
	return nil
}

// PhaseStats is one phase's distribution over the commits of a cell.
type PhaseStats struct {
	// Samples is the number of commits that recorded the phase — the
	// population the percentiles are drawn from.
	Samples int `json:"samples"`
	// Total is the phase's summed duration over those commits.
	Total time.Duration `json:"-"`
	// Share is Total's fraction of the commits' summed pipeline time, the
	// quantity that answers "where does the pipeline spend its time".
	Share float64       `json:"share"`
	P50   time.Duration `json:"-"`
	P95   time.Duration `json:"-"`
	P99   time.Duration `json:"-"`
	// The same in milliseconds, which is what the result files carry.
	TotalMs float64 `json:"total_ms"`
	P50Ms   float64 `json:"p50_ms"`
	P95Ms   float64 `json:"p95_ms"`
	P99Ms   float64 `json:"p99_ms"`
}

// MarshalJSON mirrors the durations into the millisecond fields the result
// files carry.
func (p PhaseStats) MarshalJSON() ([]byte, error) {
	type alias PhaseStats
	p.fillMillis()
	return json.Marshal(alias(p))
}

// UnmarshalJSON restores the durations from the milliseconds on the wire.
func (p *PhaseStats) UnmarshalJSON(data []byte) error {
	type alias PhaseStats
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*p = PhaseStats(a)
	ms := func(v float64) time.Duration { return time.Duration(v * float64(time.Millisecond)) }
	p.Total, p.P50, p.P95, p.P99 = ms(a.TotalMs), ms(a.P50Ms), ms(a.P95Ms), ms(a.P99Ms)
	return nil
}

func (p *PhaseStats) fillMillis() {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	p.TotalMs, p.P50Ms, p.P95Ms, p.P99Ms = ms(p.Total), ms(p.P50), ms(p.P95), ms(p.P99)
}

// commitKey identifies one ground-truth commit for the span join. The primary
// key is the backend's unique commit id (MongoDB oplog clusterTime); where the
// backend has none (PostgreSQL) it falls back to the commit instant. The fall
// back is exact there because pgoutput's microsecond resolution does not merge
// distinct commits the way MongoDB's millisecond wall time does.
//
// The instant is held as UnixNano, not as time.Time: the two sides of the join
// meet the same instant with different locations (the truth keeps the log's
// host-local Time; the adapter's spans round-trip JSON and parse back as UTC),
// and time.Time's == compares the location pointer, not the instant. int64
// equality is the instant.
type commitKey struct {
	id string
	t  int64
}

func keyOfCommit(e TruthEntry) commitKey {
	if e.CommitID != "" {
		return commitKey{id: e.CommitID}
	}
	return commitKey{t: e.DBTime.UnixNano()}
}

func keyOfSpan(s spanLog) commitKey {
	if s.CommitID != "" {
		return commitKey{id: s.CommitID}
	}
	return commitKey{t: s.CommitTime.UnixNano()}
}

// DecomposeSpans attributes each span to the ground-truth commit that carries
// the same identity and sums each phase over the commits.
//
// truth must already be restricted to this cell's own commits (SplitTruth), so
// a foreign commit does not silently inflate UnmatchedCommits.
func DecomposeSpans(truth []TruthEntry, spans []spanLog) SpanStats {
	// No spans at all is "nothing was collected", not "nothing was there to
	// collect": the adapter ran with its span recorder disabled, or the log
	// never reached the collector. Reporting that as a successful
	// decomposition would publish every commit as unmatched and invite the
	// reader to conclude the join is broken. Same distinction aggregateSpanCell
	// makes across repeats, made here for the single run.
	if len(spans) == 0 {
		return SpanStats{Err: "no spans in the adapter log (span recording disabled, or the log was not collected)"}
	}

	stats := SpanStats{Collected: true, Phases: map[Phase]PhaseStats{}}

	committed := make(map[commitKey]bool, len(truth))
	duplicates := 0
	for _, e := range truth {
		k := keyOfCommit(e)
		if (commitKey{}) == k {
			stats.UnkeyableCommits++
			continue
		}
		if committed[k] {
			duplicates++
		}
		committed[k] = true
	}
	stats.DuplicateCommits = duplicates

	// byCommit accumulates each phase's summed duration per commit, plus the
	// commit's total pipeline time (the share denominator).
	byCommit := make(map[commitKey]map[Phase]time.Duration)
	totalByCommit := make(map[commitKey]time.Duration)
	for _, s := range spans {
		phase, ok := s.phase()
		if !ok {
			continue
		}
		k := keyOfSpan(s)
		if (commitKey{}) == k || !committed[k] {
			stats.OrphanSpans++
			continue
		}
		d := time.Duration(s.DurationMS * float64(time.Millisecond))
		if byCommit[k] == nil {
			byCommit[k] = map[Phase]time.Duration{}
		}
		byCommit[k][phase] += d
		totalByCommit[k] += d
	}

	for commit, phases := range byCommit {
		stats.Commits++
		total := totalByCommit[commit]
		for _, phase := range phaseOrder {
			d, ok := phases[phase]
			if !ok {
				continue
			}
			ps := stats.Phases[phase]
			ps.Samples++
			ps.Total += d
			if total > 0 {
				ps.Share += float64(d) / float64(total)
			}
			stats.Phases[phase] = ps
		}
	}
	stats.UnmatchedCommits = len(committed) - stats.Commits

	// The share was summed per commit above; fold it into one ratio per phase.
	//
	// The denominator is every joined commit, not the commits that recorded
	// this particular phase. Dividing by the phase's own sample count would
	// weigh a phase that appeared in half the commits as if it had appeared in
	// all of them, and the shares would then no longer add up to the whole they
	// are shares of. A commit that never recorded the phase contributes a zero,
	// which is exactly what it spent there.
	for phase, ps := range stats.Phases {
		if stats.Commits > 0 {
			ps.Share /= float64(stats.Commits)
		}
		stats.Phases[phase] = ps
	}

	// One percentile pass per phase, over the per-commit phase durations.
	durs := make(map[Phase][]time.Duration)
	for _, phases := range byCommit {
		for _, phase := range phaseOrder {
			if d, ok := phases[phase]; ok {
				durs[phase] = append(durs[phase], d)
			}
		}
	}
	for phase, ds := range durs {
		ps := stats.Phases[phase]
		ps.P50, ps.P95, ps.P99 = writepath.Percentiles(ds)
		stats.Phases[phase] = ps
	}

	// The per-commit totals, for holding the decomposition against the cell's
	// end-to-end latency.
	totals := make([]time.Duration, 0, len(totalByCommit))
	for _, d := range totalByCommit {
		totals = append(totals, d)
	}
	if len(totals) > 0 {
		stats.Pipeline.P50, stats.Pipeline.P95, stats.Pipeline.P99 = writepath.Percentiles(totals)
	}
	return stats
}

// spanDropMessages are the lines measure.AsyncRecorder logs when its buffer
// dropped spans: while running, and once more at Close. Both carry the
// process's cumulative count in "dropped".
var spanDropMessages = map[string]bool{
	"event span buffer full, spans dropped":    true,
	"event span recording finished with drops": true,
}

// parseSpanDrops returns the highest cumulative drop count the drop reports in
// data carry, zero when there are none.
func parseSpanDrops(data []byte) int64 {
	var most int64
	for _, line := range bytes.Split(data, []byte("\n")) {
		start := bytes.IndexByte(line, '{')
		if start < 0 {
			continue
		}
		var l struct {
			Msg     string `json:"msg"`
			Dropped int64  `json:"dropped"`
		}
		if json.Unmarshal(line[start:], &l) != nil || !spanDropMessages[l.Msg] {
			continue
		}
		most = max(most, l.Dropped)
	}
	return most
}

// DecomposeSpansDropped is DecomposeSpans for a cell during which the process
// dropped dropped spans. Any drop leaves the decomposition not recorded, with
// the count: the join cannot tell a dropped span from a phase that took no
// time.
func DecomposeSpansDropped(truth []TruthEntry, spans []spanLog, dropped int64) SpanStats {
	if dropped > 0 {
		return SpanStats{
			Err:          fmt.Sprintf("%d spans dropped by the span buffer during the cell; the decomposition would count them as zero time", dropped),
			SpansDropped: dropped,
			Phases:       map[Phase]PhaseStats{},
		}
	}
	return DecomposeSpans(truth, spans)
}

// SpanCollector reads the adapter's span lines from its container log. It is
// the ordering run's only contact with the Docker daemon: the adapter runs as a
// compose service (see evaluation/compose), and its EVENT_METRICS=log lines
// land in the container's stdout/stderr log, which `docker logs` exposes.
//
// Reading the container by name rather than via `docker compose logs` keeps the
// harness free of the compose invocation (file list, profiles, env-file) that
// `run-ordering.sh` owns. The container name is fixed across every ordering arm
// (aas-adapter-submodel, see the compose overlays).
type SpanCollector struct {
	container string
	// since is the timestamp handed to `docker logs --since` on the next call:
	// the previous call's read instant, so each call transfers only what the
	// container logged in between. Reading the whole log every time would grow
	// quadratically over a sweep — and a multi-megabyte transfer per cell is
	// load the harness puts on the same Docker daemon it is measuring through.
	since time.Time
	// startedAt is the container's start time as Docker reports it. A change
	// means the container was recreated mid-run, and the `--since` window no
	// longer refers to the log it was computed against.
	startedAt string
	// lastWindow counts the span identities the previous call read, so the
	// second-granular overlap of the next `--since` window can be cancelled
	// against it instead of double-counting.
	lastWindow map[string]int
	// dropTotal is the highest cumulative drop count read from this
	// container, lastDropped the increase the previous call to New saw.
	dropTotal   int64
	lastDropped int64
	err         error
}

// Dropped returns how many spans the process dropped in the window the
// previous call to New read (see parseSpanDrops).
func (c *SpanCollector) Dropped() int64 { return c.lastDropped }

// NewSpanCollector returns a collector reading the adapter container's log.
func NewSpanCollector(container string) *SpanCollector {
	return &SpanCollector{container: container}
}

// New returns the span lines the container logged since the previous call.
//
// The window is `--since <previous read>`, with the boundary deliberately
// overlapping by a second (Docker's --since is second-granular and inclusive)
// and duplicates dropped by the join rather than by trusting the clock: a span
// that arrives twice matches the same commit twice, and the extra sample would
// be visible as an inflated phase — so the overlap is trimmed here instead.
//
// The adapter's spans are slog lines, which land on stderr (slog's default
// writer) — CombinedOutput is required, not a nicety: Output() would capture
// only stdout and silently return nothing, which the join then reports as a
// perfectly matched empty pipeline instead of a failure.
func (c *SpanCollector) New() ([]spanLog, error) {
	if c.err != nil {
		return nil, c.err
	}
	started, err := c.containerStart()
	if err != nil {
		c.err = err
		return nil, c.err
	}
	if started != c.startedAt {
		// First call, or the container was recreated (compose down/up between
		// cells). Either way the previous window means nothing for this log —
		// read it from the beginning.
		c.startedAt = started
		c.since = time.Time{}
		c.lastWindow = nil
		c.dropTotal = 0
	}

	args := []string{"logs"}
	if !c.since.IsZero() {
		args = append(args, "--since", c.since.UTC().Format(time.RFC3339))
	}
	args = append(args, c.container)

	readAt := time.Now()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		c.err = fmt.Errorf("ordering: docker logs %s: %w", c.container, err)
		return nil, c.err
	}
	spans := parseSpanLines(out)
	total := max(c.dropTotal, parseSpanDrops(out))
	c.lastDropped = total - c.dropTotal
	c.dropTotal = total
	// Docker's --since resolves to whole seconds, so the window re-delivers up
	// to a second of already-consumed lines. Cut them against the previous
	// window before overwriting it with this one.
	previous := c.lastWindow
	c.rememberWindow(spans)
	spans = trimSeen(spans, previous)
	c.since = readAt.Add(-time.Second)
	return spans, nil
}

// trimSeen drops the spans the previous call already returned.
//
// It counts rather than sets: a multi-event commit logs publish and store once
// per outgoing event, all under the same key, and dropping "every span whose
// key was seen before" would delete the repeats that were never returned. Each
// span seen last time cancels exactly one span this time.
func trimSeen(spans []spanLog, previous map[string]int) []spanLog {
	if len(previous) == 0 {
		return spans
	}
	remaining := make(map[string]int, len(previous))
	for k, n := range previous {
		remaining[k] = n
	}
	out := make([]spanLog, 0, len(spans))
	for _, s := range spans {
		k := spanKey(s)
		if remaining[k] > 0 {
			remaining[k]--
			continue
		}
		out = append(out, s)
	}
	return out
}

// rememberWindow records how often each span identity occurred in the window
// just read, so the next call's overlap can be cancelled against it.
func (c *SpanCollector) rememberWindow(spans []spanLog) {
	counts := make(map[string]int, len(spans))
	for _, s := range spans {
		counts[spanKey(s)]++
	}
	c.lastWindow = counts
}

// spanKey identifies one logged span by its commit and phase.
func spanKey(s spanLog) string {
	return s.CommitID + "|" + s.CommitTime.UTC().Format(time.RFC3339Nano) + "|" + s.Span
}

// containerStart reads the container's start time, the marker that tells a
// recreated container from the one the previous window was read against.
func (c *SpanCollector) containerStart() (string, error) {
	return containerStartedAt(c.container)
}

// Err returns the first collection failure, if any.
func (c *SpanCollector) Err() error { return c.err }
