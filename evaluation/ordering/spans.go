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
)

// phaseOrder is the report order, which is also the order a change flows
// through the pipeline.
var phaseOrder = []Phase{PhaseReceive, PhaseReconstruct, PhaseHandoff, PhasePublish, PhaseStore}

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
	// Phases carries one entry per phase that produced at least one sample.
	Phases map[Phase]PhaseStats `json:"phases"`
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
	Share float64 `json:"share"`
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
	stats := SpanStats{Collected: true, Phases: map[Phase]PhaseStats{}}

	committed := make(map[commitKey]bool, len(truth))
	duplicates := 0
	for _, e := range truth {
		k := keyOfCommit(e)
		if (commitKey{}) == k {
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
	// The percentiles are over per-commit durations, which were not accumulated
	// here — recomputed below in a single pass.
	for phase, ps := range stats.Phases {
		if ps.Samples > 0 {
			ps.Share /= float64(ps.Samples)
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
	return stats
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
	seen      int
	err       error
}

// NewSpanCollector returns a collector reading the adapter container's log.
func NewSpanCollector(container string) *SpanCollector {
	return &SpanCollector{container: container}
}

// New returns the span lines not yet consumed. Each call re-reads the whole
// container log and returns the tail after the previous call's position, so a
// slow docker flush cannot lose a line between two calls.
//
// The adapter's spans are slog lines, which land on stderr (slog's default
// writer) — CombinedOutput is required, not a nicety: Output() would capture
// only stdout and silently return nothing, which the join then reports as a
// perfectly matched empty pipeline instead of a failure.
func (c *SpanCollector) New() ([]spanLog, error) {
	if c.err != nil {
		return nil, c.err
	}
	out, err := exec.Command("docker", "logs", c.container).CombinedOutput()
	if err != nil {
		c.err = fmt.Errorf("ordering: docker logs %s: %w", c.container, err)
		return nil, c.err
	}
	spans := parseSpanLines(out)
	if c.seen > len(spans) {
		// The container was recreated mid-run (compose down/up between cells
		// would do this) — restart from the new container's beginning.
		c.seen = 0
	}
	delta := spans[c.seen:]
	c.seen = len(spans)
	return delta, nil
}

// Err returns the first collection failure, if any.
func (c *SpanCollector) Err() error { return c.err }