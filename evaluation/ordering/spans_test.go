package ordering

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The two sides of the join reach the same instant through different doors:
// the truth keeps the log's host-local time (pglogrepl's time.Unix), while the
// adapter's spans round-trip JSON and parse back as UTC. time.Time's ==
// compares the location pointer, not the instant, so a naive map keyed on the
// time.Time would orphan every PostgreSQL span. The join must see through the
// representation and match on the instant.
func TestDecomposeSpansJoinsAcrossLocationRepresentations(t *testing.T) {
	instant := time.Date(2026, 8, 14, 12, 2, 51, 823333000, time.UTC)
	truth := []TruthEntry{
		{Value: 1, At: instant.Add(time.Second), DBTime: instant.In(time.Local)},
	}
	spans := []spanLog{
		{Msg: "event span", Span: string(PhasePublish), CommitTime: instant, DurationMS: 2},
	}
	stats := DecomposeSpans(truth, spans)
	if stats.Commits != 1 || stats.UnmatchedCommits != 0 || stats.OrphanSpans != 0 {
		t.Fatalf("join across Local/UTC failed: commits=%d unmatched=%d orphans=%d",
			stats.Commits, stats.UnmatchedCommits, stats.OrphanSpans)
	}
	if stats.Phases[PhasePublish].Samples != 1 {
		t.Errorf("publish samples = %d, want 1", stats.Phases[PhasePublish].Samples)
	}
}

// Two commits that share one millisecond of MongoDB wall time must not merge
// into one joined commit: the oplog clusterTime (commit_id) separates them.
// Without it this cell would report one commit with doubled durations and the
// percentiles would be drawn from the wrong population.
func TestDecomposeSpansDisambiguatesByCommitID(t *testing.T) {
	sameInstant := time.Date(2026, 8, 14, 12, 0, 0, 123000000, time.UTC)
	truth := []TruthEntry{
		{Value: 1, At: sameInstant.Add(time.Second), DBTime: sameInstant, CommitID: "10_1"},
		{Value: 2, At: sameInstant.Add(time.Second), DBTime: sameInstant, CommitID: "10_2"},
	}

	spans := []spanLog{
		{Msg: "event span", Span: string(PhaseReceive), CommitTime: sameInstant, CommitID: "10_1", DurationMS: 0.1},
		{Msg: "event span", Span: string(PhaseReconstruct), CommitTime: sameInstant, CommitID: "10_1", DurationMS: 1},
		{Msg: "event span", Span: string(PhaseHandoff), CommitTime: sameInstant, CommitID: "10_1", DurationMS: 0.5},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: sameInstant, CommitID: "10_1", DurationMS: 7},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: sameInstant, CommitID: "10_1", DurationMS: 3},
		{Msg: "event span", Span: string(PhaseReceive), CommitTime: sameInstant, CommitID: "10_2", DurationMS: 0.2},
		{Msg: "event span", Span: string(PhaseReconstruct), CommitTime: sameInstant, CommitID: "10_2", DurationMS: 2},
		{Msg: "event span", Span: string(PhaseHandoff), CommitTime: sameInstant, CommitID: "10_2", DurationMS: 1},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: sameInstant, CommitID: "10_2", DurationMS: 8},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: sameInstant, CommitID: "10_2", DurationMS: 4},
	}

	stats := DecomposeSpans(truth, spans)
	if stats.Commits != 2 {
		t.Fatalf("commits = %d, want 2 (clusterTime keeps the same-instant commits apart)", stats.Commits)
	}
	if stats.DuplicateCommits != 0 {
		t.Errorf("duplicate commits = %d, want 0", stats.DuplicateCommits)
	}
	if stats.OrphanSpans != 0 || stats.UnmatchedCommits != 0 {
		t.Errorf("join leaked: orphans=%d unmatched=%d, want 0/0", stats.OrphanSpans, stats.UnmatchedCommits)
	}
	// Without the ID both commits would merge and publish total would be 7+8=15
	// under one commit; with the ID they stay separate and total is still 15 but
	// over two samples.
	pub := stats.Phases[PhasePublish]
	if pub.Samples != 2 {
		t.Errorf("publish samples = %d, want 2 (one per commit)", pub.Samples)
	}
	if pub.Total != 15*time.Millisecond {
		t.Errorf("publish total = %v, want 15ms", pub.Total)
	}
	// p50 over [7,8] is 7 (nearest-rank over 2 samples).
	if pub.P50 != 7*time.Millisecond {
		t.Errorf("publish p50 = %v, want 7ms (per-commit durations, unmerged)", pub.P50)
	}
}

// spanAt renders one "event span" log line the adapter emits, in the shape
// internal/measure.LogRecorder writes (JSON with msg "event span").
func spanAt(phase Phase, commit time.Time, durationMS float64) []byte {
	return []byte(fmt.Sprintf(
		`{"time":"2026-08-14T12:00:00Z","level":"INFO","msg":"event span","span":%q,`+
			`"source":"mongodb-submodel-repo","commit_time":%q,"duration_ms":%.1f}`,
		string(phase), commit.Format(time.RFC3339Nano), durationMS))
}

func truthAtCommit(value int64, commit time.Time) TruthEntry {
	return TruthEntry{Value: value, At: commit.Add(time.Second), DBTime: commit}
}

// parseSpanLines must survive the docker log prefix (the 8-byte header plus the
// timestamp prefix in `docker logs` output) and skip non-span lines.
func TestParseSpanLinesSkipsNoiseAndPrefix(t *testing.T) {
	commit := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	raw := append([]byte("2026-08-14T12:00:00.000000000Z adapter stdout P "), spanAt(PhasePublish, commit, 5)...)
	raw = append(raw, []byte("\nsome other log line\n")...)
	raw = append(raw, spanAt(PhaseStore, commit, 2)...)
	raw = append(raw, []byte("\n")...)

	spans := parseSpanLines(raw)
	if len(spans) != 2 {
		t.Fatalf("parsed %d spans, want 2", len(spans))
	}
	if spans[0].Span != string(PhasePublish) || spans[0].CommitTime != commit {
		t.Errorf("span 0 = %+v, want publish for %v", spans[0], commit)
	}
	if spans[1].Span != string(PhaseStore) {
		t.Errorf("span 1 = %+v, want store", spans[1])
	}
}

// DecomposeSpans must attribute each span to the commit carrying the same
// database instant and sum each phase over the commits — including several
// publish/store spans of one multi-event commit.
func TestDecomposeSpansJoinsByCommitTime(t *testing.T) {
	c1 := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	c2 := c1.Add(10 * time.Millisecond)
	truth := []TruthEntry{truthAtCommit(1, c1), truthAtCommit(2, c2)}

	spans := []spanLog{
		{Msg: "event span", Span: string(PhaseReceive), CommitTime: c1, DurationMS: 0.1},
		{Msg: "event span", Span: string(PhaseReconstruct), CommitTime: c1, DurationMS: 1},
		{Msg: "event span", Span: string(PhaseHandoff), CommitTime: c1, DurationMS: 0.5},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: c1, DurationMS: 7},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: c1, DurationMS: 3},
		// c2's transaction produced two events: two publish + two store spans.
		{Msg: "event span", Span: string(PhaseReceive), CommitTime: c2, DurationMS: 0.1},
		{Msg: "event span", Span: string(PhaseReconstruct), CommitTime: c2, DurationMS: 2},
		{Msg: "event span", Span: string(PhaseHandoff), CommitTime: c2, DurationMS: 1},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: c2, DurationMS: 6},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: c2, DurationMS: 6},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: c2, DurationMS: 2},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: c2, DurationMS: 2},
		// A foreign commit's span — no ground-truth entry carries its instant.
		{Msg: "event span", Span: string(PhasePublish), CommitTime: c2.Add(5 * time.Millisecond), DurationMS: 1},
	}

	stats := DecomposeSpans(truth, spans)
	if !stats.Collected {
		t.Fatal("Collected should be true")
	}
	if stats.Commits != 2 || stats.UnmatchedCommits != 0 {
		t.Errorf("commits=%d unmatched=%d, want 2/0", stats.Commits, stats.UnmatchedCommits)
	}
	if stats.OrphanSpans != 1 {
		t.Errorf("orphan spans = %d, want 1", stats.OrphanSpans)
	}

	pub := stats.Phases[PhasePublish]
	if pub.Samples != 2 {
		t.Errorf("publish samples = %d, want 2 (both commits)", pub.Samples)
	}
	// c1 publish = 7ms, c2 publish = 6+6 = 12ms → total 19ms.
	if pub.Total != 19*time.Millisecond {
		t.Errorf("publish total = %v, want 19ms (multi-event commit summed)", pub.Total)
	}

	// c1 total = 0.1+1+0.5+7+3 = 11.6ms; publish share = 7/11.6.
	// c2 total = 0.1+2+1+12+4 = 19.1ms; publish share = 12/19.1.
	// Mean of the two per-commit shares ≈ 0.6034/0.6283.
	c1Share := 7.0 / 11.6
	c2Share := 12.0 / 19.1
	wantShare := (c1Share + c2Share) / 2
	if got := pub.Share; got < wantShare-0.001 || got > wantShare+0.001 {
		t.Errorf("publish share = %.4f, want ~%.4f (mean of per-commit shares)", got, wantShare)
	}

	// p50 of the per-commit publish durations: [7, 12] → nearest-rank p50
	// over 2 samples is the lower one, 7ms.
	if pub.P50 != 7*time.Millisecond {
		t.Errorf("publish p50 = %v, want 7ms (per-commit durations, not spans)", pub.P50)
	}
}

// A commit whose spans are entirely absent is counted as unmatched; phases that
// never appeared stay out of the map rather than reporting a zero.
func TestDecomposeSpansCountsMissingCommit(t *testing.T) {
	c1 := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	c2 := c1.Add(10 * time.Millisecond)
	truth := []TruthEntry{truthAtCommit(1, c1), truthAtCommit(2, c2)}

	// c1 has a full span set; c2 has none at all.
	spans := []spanLog{
		{Msg: "event span", Span: string(PhaseReceive), CommitTime: c1, DurationMS: 0.1},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: c1, DurationMS: 7},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: c1, DurationMS: 3},
	}

	stats := DecomposeSpans(truth, spans)
	if stats.Commits != 1 || stats.UnmatchedCommits != 1 {
		t.Errorf("commits=%d unmatched=%d, want 1/1", stats.Commits, stats.UnmatchedCommits)
	}
	if len(stats.Phases) != 3 {
		t.Errorf("phases = %v, want only the observed phases", stats.Phases)
	}
	if _, ok := stats.Phases[PhaseHandoff]; ok {
		t.Error("handoff present but never recorded")
	}
}

// An empty span stream is "not collected", not "collected and empty". The
// adapter ran with its span recorder off, or the log never reached the
// collector; reporting a successful decomposition would mark every commit
// unmatched and read as a broken join.
func TestDecomposeSpansEmptyStream(t *testing.T) {
	c1 := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	truth := []TruthEntry{truthAtCommit(1, c1)}

	stats := DecomposeSpans(truth, nil)
	if stats.Collected {
		t.Errorf("stats = %+v, want not collected", stats)
	}
	if stats.Err == "" {
		t.Error("Err empty, want the reason the decomposition is unavailable")
	}
	if stats.Commits != 0 || stats.UnmatchedCommits != 0 {
		t.Errorf("stats = %+v, want no commit counts on an uncollected decomposition", stats)
	}
	if len(stats.Phases) != 0 {
		t.Errorf("phases = %v, want empty map", stats.Phases)
	}
}

// SpanStats must survive the JSON round trip the result files take, with the
// millisecond fields and the durations in step.
func TestSpanStatsJSONRoundTrip(t *testing.T) {
	c1 := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	spans := []spanLog{
		{Msg: "event span", Span: string(PhaseReceive), CommitTime: c1, DurationMS: 0.1},
		{Msg: "event span", Span: string(PhasePublish), CommitTime: c1, DurationMS: 7},
		{Msg: "event span", Span: string(PhaseStore), CommitTime: c1, DurationMS: 3},
	}
	stats := DecomposeSpans([]TruthEntry{truthAtCommit(1, c1)}, spans)

	data, err := json.Marshal(stats)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back SpanStats
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if back.Phases[PhasePublish].Total != 7*time.Millisecond {
		t.Errorf("round-tripped publish total = %v, want 7ms", back.Phases[PhasePublish].Total)
	}
	if back.Phases[PhasePublish].P50 != 7*time.Millisecond {
		t.Errorf("round-tripped publish p50 = %v, want 7ms", back.Phases[PhasePublish].P50)
	}
}

// A collector pointed at a non-existent container must report a failure, not
// silently return nothing — a run whose decomposition vanished needs to know.
func TestSpanCollectorReportsDockerFailure(t *testing.T) {
	c := NewSpanCollector("no-such-container-anywhere")
	_, err := c.New()
	if err == nil {
		t.Fatal("collector returned no error for a missing container")
	}
}

func TestParseSpanLinesIgnoresUnknownPhase(t *testing.T) {
	commit := time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	raw := []byte(`{"msg":"event span","span":"bogus","commit_time":"` +
		commit.Format(time.RFC3339Nano) + `","duration_ms":1}`)
	if got := parseSpanLines(raw); len(got) != 0 {
		t.Errorf("parsed %d spans, want 0 for an unknown phase", len(got))
	}
}

// renderSpanCell must state that the decomposition was not recorded rather than
// silently omitting the section, and must render the phases in pipeline order
// with their p50 and share.
func TestRenderSpanCell(t *testing.T) {
	noData := renderSpanCell(LatencyCell{Concurrency: 10, Arm: ArmAdapter})
	if !strings.Contains(noData, "not recorded") {
		t.Errorf("no-data cell rendered %q, want an explicit not-recorded note", noData)
	}

	cell := LatencyCell{
		Concurrency: 10,
		Arm:         ArmAdapter,
		Spans: SpanCell{
			Collected:        true,
			Repeats:          2,
			Commits:          200,
			UnmatchedCommits: 1,
			OrphanSpans:      3,
			DuplicateCommits: 4,
			Pipeline:         Spread{Median: 20 * time.Millisecond, Min: 20 * time.Millisecond, Max: 20 * time.Millisecond},
			Phases: map[Phase]PhaseCell{
				PhaseReceive: {Repeats: 2, Samples: 200, P50: Spread{Median: 1 * time.Millisecond, Min: 1 * time.Millisecond, Max: 1 * time.Millisecond}, Share: RatioSpread{Median: 0.01, Min: 0.01, Max: 0.01}},
				PhasePublish: {Repeats: 2, Samples: 200, P50: Spread{Median: 12 * time.Millisecond, Min: 10 * time.Millisecond, Max: 15 * time.Millisecond}, Share: RatioSpread{Median: 0.6, Min: 0.55, Max: 0.65}},
			},
		},
	}
	out := renderSpanCell(cell)
	for _, want := range []string{"| receive |", "| publish |", "12.0 ms (10.0", "60.0% (55.0",
		"Matched commits 200; unmatched 1; orphan spans 3; duplicate commit keys 4."} {
		if !strings.Contains(out, want) {
			t.Errorf("rendered span cell missing %q:\n%s", want, out)
		}
	}
	if strings.Index(out, "receive") > strings.Index(out, "publish") {
		t.Error("phases rendered out of pipeline order")
	}
}

// renderRunSpanCell must keep the per-run report's decomposition in sync with
// the aggregated one — same phases, same order, share rendered as a percentage.
func TestRenderRunSpanCell(t *testing.T) {
	arm := ArmResult{
		Arm: ArmAdapter,
		Spans: &SpanStats{
			Collected: true,
			Commits:   100,
			Phases: map[Phase]PhaseStats{
				PhasePublish: {Samples: 100, P50: 12 * time.Millisecond, P95: 30 * time.Millisecond, P99: 50 * time.Millisecond, Share: 0.6},
			},
		},
	}
	out := renderRunSpanCell(arm, 10)
	for _, want := range []string{"| publish |", "12.0 ms", "60.0%", "Matched commits 100"} {
		if !strings.Contains(out, want) {
			t.Errorf("run span cell missing %q:\n%s", want, out)
		}
	}

	// The in-request arm never carries span data and must render nothing.
	if got := renderRunSpanCell(ArmResult{Arm: ArmBasyx}, 10); got != "" {
		t.Errorf("basyx arm rendered %q, want empty", got)
	}
}

// The share of a phase is its part of the commits' pipeline time, and the
// denominator is every joined commit — not the commits that happened to record
// that phase. A phase seen in half the commits owns half of what it would own
// had it been seen in all of them; dividing by its own sample count would
// report it as if it were always there, and the shares would stop adding up to
// the whole they are shares of.
func TestDecomposeSpansSharesUseEveryCommitAsDenominator(t *testing.T) {
	truth := []TruthEntry{{CommitID: "a"}, {CommitID: "b"}}
	spans := []spanLog{
		// Commit a: one publish, nothing else — publish is 100% of its time.
		{Msg: "event span", Span: "publish", CommitID: "a", DurationMS: 10},
		// Commit b: one store, nothing else — store is 100% of its time.
		{Msg: "event span", Span: "store", CommitID: "b", DurationMS: 10},
	}

	stats := DecomposeSpans(truth, spans)
	if stats.Commits != 2 {
		t.Fatalf("Commits = %d, want 2", stats.Commits)
	}
	for _, phase := range []Phase{PhasePublish, PhaseStore} {
		if got := stats.Phases[phase].Share; got < 0.49 || got > 0.51 {
			t.Errorf("%s share = %.3f, want ~0.5 (one of two commits spent all its time there)", phase, got)
		}
	}
	// Every commit's time is accounted for exactly once, so the shares of the
	// phases sum to one.
	var sum float64
	for _, ps := range stats.Phases {
		sum += ps.Share
	}
	if sum < 0.99 || sum > 1.01 {
		t.Errorf("shares sum to %.3f, want 1.0 — the decomposition must partition the pipeline time", sum)
	}
}

// The pipeline total is the per-commit sum of the phases; it is what the report
// holds against the end-to-end latency to show how much of it the spans explain.
func TestDecomposeSpansReportsThePipelineTotal(t *testing.T) {
	truth := []TruthEntry{{CommitID: "a"}}
	spans := []spanLog{
		{Msg: "event span", Span: "reconstruct", CommitID: "a", DurationMS: 2},
		{Msg: "event span", Span: "publish", CommitID: "a", DurationMS: 3},
		{Msg: "event span", Span: "store", CommitID: "a", DurationMS: 5},
	}

	stats := DecomposeSpans(truth, spans)
	if want := 10 * time.Millisecond; stats.Pipeline.P50 != want {
		t.Errorf("Pipeline.P50 = %s, want %s (2+3+5 ms)", stats.Pipeline.P50, want)
	}
}

// The coverage sentence is the one line that would have caught a decomposition
// explaining 2% of the measured latency. It must name the remainder rather than
// leaving the reader to subtract two tables.
func TestRenderSpanCoverageNamesTheRemainder(t *testing.T) {
	out := renderSpanCoverage(6*time.Millisecond, 300*time.Millisecond)
	for _, want := range []string{"6.0 ms", "300.0 ms", "2%", "294.0 ms"} {
		if !strings.Contains(out, want) {
			t.Errorf("coverage line missing %q:\n%s", want, out)
		}
	}
	if got := renderSpanCoverage(0, 300*time.Millisecond); got != "" {
		t.Errorf("coverage line for an empty decomposition = %q, want nothing rather than a bogus 0%%", got)
	}
}

// Docker's --since is second-granular, so consecutive reads overlap. The
// overlap must be cancelled span by span: dropping every identity seen before
// would delete the repeated publish/store spans of a multi-event commit, which
// were never returned.
func TestTrimSeenCancelsTheOverlapPerOccurrence(t *testing.T) {
	span := func(phase, id string) spanLog {
		return spanLog{Msg: "event span", Span: phase, CommitID: id, DurationMS: 1}
	}
	previous := map[string]int{
		spanKey(span("publish", "a")): 1,
		spanKey(span("store", "a")):   1,
	}
	// The new window re-delivers commit a's two spans and adds commit b's, plus
	// a second publish for a (a multi-event commit) that is genuinely new.
	window := []spanLog{
		span("publish", "a"), span("store", "a"), span("publish", "a"), span("publish", "b"),
	}

	got := trimSeen(window, previous)
	if len(got) != 2 {
		t.Fatalf("trimSeen returned %d spans, want 2 (the second publish of a, and b's)", len(got))
	}
	if got[0].CommitID != "a" || got[0].Span != "publish" {
		t.Errorf("first kept span = %+v, want a's repeated publish", got[0])
	}
	if got[1].CommitID != "b" {
		t.Errorf("second kept span = %+v, want commit b's", got[1])
	}
}

// With no previous window every span is new.
func TestTrimSeenKeepsEverythingOnTheFirstRead(t *testing.T) {
	window := []spanLog{{Msg: "event span", Span: "publish", CommitID: "a"}}
	if got := trimSeen(window, nil); len(got) != 1 {
		t.Errorf("trimSeen(first read) dropped %d of 1 spans", 1-len(got))
	}
}
