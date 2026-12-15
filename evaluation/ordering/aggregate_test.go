package ordering

import (
	"strings"
	"testing"
	"time"
)

// run builds a one-cell result for one label, with the given per-arm p50s.
func run(label string, concurrency int, gateClean bool, p50s map[Arm]time.Duration) Result {
	r := Result{Config: label, Backend: BackendMongo, Transport: TransportKafka}
	for arm := range p50s {
		defects := Defects{ObservedEvents: 10}
		if !gateClean {
			defects.Lost = 1
		}
		r.Gate.Arms = append(r.Gate.Arms, ArmResult{Arm: arm, Defects: defects})
	}
	cell := CellResult{
		Concurrency: concurrency,
		ReaderLag:   ReaderLag{Samples: 5, P50: 2 * time.Millisecond},
	}
	// Deterministic arm order in the fixture; the aggregator sorts anyway.
	for _, arm := range []Arm{ArmBasyx, ArmAdapter} {
		p50, ok := p50s[arm]
		if !ok {
			continue
		}
		cell.Arms = append(cell.Arms, ArmResult{
			Arm:     arm,
			Latency: Latency{Samples: 100, P50: p50, P95: p50 * 2, P99: p50 * 3},
		})
	}
	r.Cells = append(r.Cells, cell)
	return r
}

// TestAggregateLatencyTakesTheMedianOfTheRepeats is the whole point of running
// k sweeps: one sweep cannot separate an effect from run-to-run noise, so the
// reported value must be the median with the range beside it.
func TestAggregateLatencyTakesTheMedianOfTheRepeats(t *testing.T) {
	results := []Result{
		run("mongo-kafka", 10, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond}),
		run("mongo-kafka", 10, true, map[Arm]time.Duration{ArmAdapter: 30 * time.Millisecond}),
		run("mongo-kafka", 10, true, map[Arm]time.Duration{ArmAdapter: 20 * time.Millisecond}),
	}

	aggs := AggregateLatency(results)
	if len(aggs) != 1 {
		t.Fatalf("got %d aggregates, want 1", len(aggs))
	}
	agg := aggs[0]
	if agg.Repeats != 3 {
		t.Errorf("repeats = %d, want 3", agg.Repeats)
	}
	if len(agg.Cells) != 1 {
		t.Fatalf("got %d cells, want 1", len(agg.Cells))
	}
	cell := agg.Cells[0]
	if cell.P50.Median != 20*time.Millisecond {
		t.Errorf("p50 median = %v, want 20ms", cell.P50.Median)
	}
	if cell.P50.Min != 10*time.Millisecond || cell.P50.Max != 30*time.Millisecond {
		t.Errorf("p50 range = %v–%v, want 10ms–30ms", cell.P50.Min, cell.P50.Max)
	}
	// Counts are summed, not medianed: a repeat that lost half its events must
	// stay visible in the total rather than being averaged away.
	if cell.Samples != 300 {
		t.Errorf("samples = %d, want 300 (summed across repeats)", cell.Samples)
	}
}

// TestAggregateLatencyKeepsTheArmsApart: concurrency alone as a key would merge
// the in-request publisher's distribution with the CDC one and report a median
// belonging to neither.
func TestAggregateLatencyKeepsTheArmsApart(t *testing.T) {
	results := []Result{
		run("mongo-kafka", 10, true, map[Arm]time.Duration{
			ArmBasyx:   -5 * time.Millisecond,
			ArmAdapter: 25 * time.Millisecond,
		}),
	}

	agg := AggregateLatency(results)[0]
	if len(agg.Cells) != 2 {
		t.Fatalf("got %d cells, want 2 (one per arm)", len(agg.Cells))
	}
	byArm := map[Arm]LatencyCell{}
	for _, c := range agg.Cells {
		byArm[c.Arm] = c
	}
	if got := byArm[ArmBasyx].P50.Median; got != -5*time.Millisecond {
		t.Errorf("basyx p50 = %v, want -5ms", got)
	}
	if got := byArm[ArmAdapter].P50.Median; got != 25*time.Millisecond {
		t.Errorf("adapter p50 = %v, want 25ms", got)
	}
}

// TestAggregateLatencyFlagsAFailedGateInAnyRepeat: the gate is the precondition
// for reading any latency figure, so one bad repeat must taint the label rather
// than be outvoted by the clean ones.
func TestAggregateLatencyFlagsAFailedGateInAnyRepeat(t *testing.T) {
	results := []Result{
		run("mongo-kafka", 10, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond}),
		run("mongo-kafka", 10, false, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond}),
		run("mongo-kafka", 10, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond}),
	}

	agg := AggregateLatency(results)[0]
	if agg.GateClean {
		t.Error("GateClean = true although a repeat's gate reported a defect")
	}
	report := RenderLatencyReport(results, LatencyConstants{})
	if !strings.Contains(report, "sanity gate failed") {
		t.Error("the report does not warn that the sanity gate failed")
	}
}

// TestAggregateLatencyIgnoresTheGateLatency: the gate runs on a fresh
// replication stream, whose start-up burst can give the CDC arm a negative
// sample (see Latency.Negative). The aggregate must take its figures from the
// measured cells alone, so neither the gate's samples nor its negatives may
// reach a cell.
func TestAggregateLatencyIgnoresTheGateLatency(t *testing.T) {
	r := run("postgres-kafka-pcn", 1, true, map[Arm]time.Duration{ArmAdapter: 30 * time.Millisecond})
	r.Gate.Arms[0].Latency = Latency{Samples: 1000, Negative: 1, Min: -20 * time.Millisecond, P50: 9 * time.Second}

	agg := AggregateLatency([]Result{r})[0]
	if !agg.GateClean {
		t.Fatal("GateClean = false, want true: a negative sample is not a gate defect")
	}
	if len(agg.Cells) != 1 {
		t.Fatalf("got %d cells, want 1 (the gate is no cell)", len(agg.Cells))
	}
	cell := agg.Cells[0]
	if cell.Samples != 100 || cell.Negative != 0 || cell.P50.Median != 30*time.Millisecond {
		t.Errorf("cell samples=%d negative=%d p50=%v, want 100, 0, 30ms from the measured cell only",
			cell.Samples, cell.Negative, cell.P50.Median)
	}
}

// TestAggregateLatencyDoesNotMixLabels: two configurations in one directory are
// two runs, and folding them together would state a median no stack produced.
func TestAggregateLatencyDoesNotMixLabels(t *testing.T) {
	results := []Result{
		run("mongo-kafka", 10, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond}),
		run("mongo-mqtt", 10, true, map[Arm]time.Duration{ArmAdapter: 40 * time.Millisecond}),
	}

	aggs := AggregateLatency(results)
	if len(aggs) != 2 {
		t.Fatalf("got %d aggregates, want 2", len(aggs))
	}
	if aggs[0].Config != "mongo-kafka" || aggs[1].Config != "mongo-mqtt" {
		t.Errorf("labels = %q, %q, want sorted mongo-kafka, mongo-mqtt", aggs[0].Config, aggs[1].Config)
	}
}

// TestRenderSpreadOmitsAZeroWidthRange: a single measurement printed with a
// range would suggest a dispersion nobody measured.
func TestRenderSpreadOmitsAZeroWidthRange(t *testing.T) {
	one := Spread{Median: 12 * time.Millisecond, Min: 12 * time.Millisecond, Max: 12 * time.Millisecond}
	if got := renderSpread(one); strings.Contains(got, "–") {
		t.Errorf("renderSpread(single measurement) = %q, want no range", got)
	}
	many := Spread{Median: 12 * time.Millisecond, Min: 10 * time.Millisecond, Max: 15 * time.Millisecond}
	if got := renderSpread(many); !strings.Contains(got, "–") {
		t.Errorf("renderSpread(spread) = %q, want a range", got)
	}
}

// TestRenderLagUnavailableIsNotZero: log records that carried no database
// instant leave the bound unknown. Rendering it as "0.0 ms" would read as a
// reader that kept up perfectly.
func TestRenderLagUnavailableIsNotZero(t *testing.T) {
	if got := renderLagSpread(LatencyCell{ReaderLagSamples: 0}); got != "n/a" {
		t.Errorf("renderLagSpread(no samples) = %q, want %q", got, "n/a")
	}
}

// TestWriteResultDoesNotOverwriteAWithinTheSameSecond: repeats run back to back
// and the file name is second-resolution. A collision that overwrote would
// leave a "5 repeats" run reporting a median over 4.
func TestWriteResultDoesNotOverwriteWithinTheSameSecond(t *testing.T) {
	dir := t.TempDir()
	ts := time.Date(2026, 8, 13, 9, 0, 0, 0, time.UTC)

	first, err := WriteResult(dir, Result{Config: "mongo-kafka", Timestamp: ts})
	if err != nil {
		t.Fatalf("first WriteResult: %v", err)
	}
	second, err := WriteResult(dir, Result{Config: "mongo-kafka", Timestamp: ts})
	if err != nil {
		t.Fatalf("second WriteResult: %v", err)
	}
	if first == second {
		t.Fatalf("both repeats wrote to %s — the second overwrote the first", first)
	}
	results, err := LoadResults(dir)
	if err != nil {
		t.Fatalf("load results: %v", err)
	}
	if len(results) != 2 {
		t.Errorf("loaded %d results, want 2", len(results))
	}
}

// spanRun builds a one-cell result carrying an adapter pipeline decomposition,
// for the fold tests below.
func spanRun(publishP50 time.Duration, publishShare float64) Result {
	stats := SpanStats{
		Collected: true,
		Commits:   100,
		Phases: map[Phase]PhaseStats{
			PhasePublish: {Samples: 100, P50: publishP50, Share: publishShare},
		},
	}
	r := Result{Config: "mongo-kafka", Backend: BackendMongo, Transport: TransportKafka}
	cell := CellResult{Concurrency: 10}
	cell.Arms = append(cell.Arms, ArmResult{Arm: ArmAdapter, Latency: Latency{Samples: 100}, Spans: &stats})
	r.Cells = append(r.Cells, cell)
	return r
}

// TestAggregateSpanCellFoldsAcrossRepeats: the phase p50 is spread like every
// other latency figure (median with range), while commit counts are summed.
func TestAggregateSpanCellFoldsAcrossRepeats(t *testing.T) {
	results := []Result{
		spanRun(10*time.Millisecond, 0.6),
		spanRun(20*time.Millisecond, 0.5),
		spanRun(30*time.Millisecond, 0.7),
	}

	cell := AggregateLatency(results)[0].Cells[0]
	if cell.Spans.Repeats != 3 || cell.Spans.Commits != 300 {
		t.Errorf("spans repeats=%d commits=%d, want 3/300 (counts summed)", cell.Spans.Repeats, cell.Spans.Commits)
	}
	if cell.Spans.Phases[PhasePublish].P50.Median != 20*time.Millisecond {
		t.Errorf("publish p50 median = %v, want 20ms", cell.Spans.Phases[PhasePublish].P50.Median)
	}
	if cell.Spans.Phases[PhasePublish].P50.Min != 10*time.Millisecond ||
		cell.Spans.Phases[PhasePublish].P50.Max != 30*time.Millisecond {
		t.Errorf("publish p50 range = %v–%v, want 10ms–30ms",
			cell.Spans.Phases[PhasePublish].P50.Min, cell.Spans.Phases[PhasePublish].P50.Max)
	}
	share := cell.Spans.Phases[PhasePublish].Share
	if share.Median != 0.6 {
		t.Errorf("publish share median = %.3f, want 0.6", share.Median)
	}
}

// TestAggregateSpanCellFlagsACollectionFailure: one repeat whose span stream
// was unreadable marks the whole cell's decomposition as partial, even when the
// other repeats are complete.
func TestAggregateSpanCellFlagsACollectionFailure(t *testing.T) {
	broken := spanRun(10*time.Millisecond, 0.6)
	broken.Cells[0].Arms[0].Spans = &SpanStats{Collected: false, Err: "docker: no such container"}
	results := []Result{spanRun(10*time.Millisecond, 0.6), broken}

	cell := AggregateLatency(results)[0].Cells[0]
	if cell.Spans.Collected {
		t.Error("Collected = true although one repeat's span stream was unreadable")
	}
	// The readable repeat still contributes.
	if cell.Spans.Repeats != 1 || cell.Spans.Commits != 100 {
		t.Errorf("spans repeats=%d commits=%d, want 1/100", cell.Spans.Repeats, cell.Spans.Commits)
	}
}

// TestAggregateSpanCellSkipsNonAdapterArms: the in-request arm never carries
// span data. Its absence is not a collection failure — but it is not a
// successful collection either. "Nothing was collected" must not be reported as
// Collected, or an empty decomposition reads like a measured one; Repeats is
// what separates the two, and Collected follows it.
func TestAggregateSpanCellSkipsNonAdapterArms(t *testing.T) {
	r := Result{Config: "mongo-kafka", Backend: BackendMongo, Transport: TransportKafka}
	cell := CellResult{Concurrency: 10}
	cell.Arms = append(cell.Arms, ArmResult{Arm: ArmBasyx, Latency: Latency{Samples: 100}})
	r.Cells = append(r.Cells, cell)

	agg := AggregateLatency([]Result{r})[0].Cells[0].Spans
	if agg.Collected || agg.Repeats != 0 {
		t.Errorf("spans = %+v, want not-collected with zero repeats (no adapter arm)", agg)
	}
}

// A cell whose repeats all carried spans is collected, and the aggregate must
// carry the join's own health numbers through — including the duplicate count,
// which exists precisely to make a silently shrunk population visible.
func TestAggregateSpanCellCarriesTheJoinHealth(t *testing.T) {
	one := spanRun(10*time.Millisecond, 0.6)
	one.Cells[0].Arms[0].Spans.DuplicateCommits = 7
	one.Cells[0].Arms[0].Spans.Pipeline = PipelineStats{P50: 20 * time.Millisecond}
	two := spanRun(10*time.Millisecond, 0.6)
	two.Cells[0].Arms[0].Spans.DuplicateCommits = 5
	two.Cells[0].Arms[0].Spans.Pipeline = PipelineStats{P50: 30 * time.Millisecond}

	cell := AggregateLatency([]Result{one, two})[0].Cells[0].Spans
	if !cell.Collected {
		t.Error("Collected = false although both repeats carried spans")
	}
	if cell.DuplicateCommits != 12 {
		t.Errorf("DuplicateCommits = %d, want 12 (summed across repeats)", cell.DuplicateCommits)
	}
	if cell.Pipeline.Min != 20*time.Millisecond || cell.Pipeline.Max != 30*time.Millisecond {
		t.Errorf("Pipeline spread = %+v, want 20ms–30ms", cell.Pipeline)
	}
}

// pgRun is run() on the PostgreSQL backend, measured on the given stack start
// ("" = a file written before the start was recorded).
func pgRun(start string, p50 time.Duration) Result {
	r := run("postgres-kafka", 1, true, map[Arm]time.Duration{ArmAdapter: p50})
	r.Backend = BackendPostgres
	r.StackStart = start
	return r
}

// TestAggregateLatencyCountsStackStarts: on PostgreSQL the latency varies per
// stack start (the replica's COMMIT), so the unit of replication is the
// start. One repeat per start gives as many starts as repeats, and the report
// carries no warning.
func TestAggregateLatencyCountsStackStarts(t *testing.T) {
	results := []Result{
		pgRun("20261206T101500Z/1", 11*time.Millisecond),
		pgRun("20261206T101500Z/2", 15*time.Millisecond),
	}
	agg := AggregateLatency(results)[0]
	if agg.Repeats != 2 || agg.StackStarts != 2 || agg.UnknownStackStarts != 0 {
		t.Fatalf("repeats/starts/unknown = %d/%d/%d, want 2/2/0", agg.Repeats, agg.StackStarts, agg.UnknownStackStarts)
	}
	if agg.SharesStackStarts() {
		t.Error("SharesStackStarts = true with one repeat per start")
	}
	report := RenderLatencyReport(results, LatencyConstants{})
	if strings.Contains(report, "stack start(s).**") {
		t.Error("the report warns about shared stack starts although every repeat had its own")
	}
	if !strings.Contains(report, "2 repeat(s) on 2 stack start(s); median") {
		t.Errorf("the report does not name the number of stack starts:\n%s", report)
	}
}

// TestAggregateLatencyFlagsRepeatsSharingAStackStart is the shared-stack-start gate: three
// repeats on one stack look like k=3 but are one replicate, and the range
// cannot show the start-to-start variance.
func TestAggregateLatencyFlagsRepeatsSharingAStackStart(t *testing.T) {
	results := []Result{
		pgRun("20261204T074100Z/1", 19*time.Millisecond),
		pgRun("20261204T074100Z/1", 20*time.Millisecond),
		pgRun("20261204T074100Z/1", 18*time.Millisecond),
	}
	agg := AggregateLatency(results)[0]
	if agg.StackStarts != 1 {
		t.Fatalf("StackStarts = %d, want 1", agg.StackStarts)
	}
	if !agg.SharesStackStarts() {
		t.Error("SharesStackStarts = false for three repeats on one start")
	}
	report := RenderLatencyReport(results, LatencyConstants{})
	if !strings.Contains(report, "3 repeat(s) on 1 stack start(s).") {
		t.Errorf("the report does not flag the shared stack start:\n%s", report)
	}
}

// TestAggregateLatencyCountsUnrecordedStackStartsAsUnknown: files written
// before the field existed must neither pass as distinct starts nor be
// reported as sharing one.
func TestAggregateLatencyCountsUnrecordedStackStartsAsUnknown(t *testing.T) {
	results := []Result{
		pgRun("", 11*time.Millisecond),
		pgRun("", 12*time.Millisecond),
		pgRun("20261206T101500Z/1", 13*time.Millisecond),
	}
	agg := AggregateLatency(results)[0]
	if agg.StackStarts != 1 || agg.UnknownStackStarts != 2 {
		t.Fatalf("starts/unknown = %d/%d, want 1/2", agg.StackStarts, agg.UnknownStackStarts)
	}
	if agg.SharesStackStarts() {
		t.Error("SharesStackStarts = true although only one repeat recorded its start")
	}
	report := RenderLatencyReport(results, LatencyConstants{})
	if !strings.Contains(report, "2 repeat(s) did not record their stack start.") {
		t.Errorf("the report does not name the unrecorded starts:\n%s", report)
	}
	if !strings.Contains(report, "3 repeat(s); median") {
		t.Errorf("the header counts starts although two repeats recorded none:\n%s", report)
	}
}

// TestRenderLatencyReportNamesSharedAndUnrecordedStartsTogether: old files
// beside new ones that shared a start need both notes, not only the first.
func TestRenderLatencyReportNamesSharedAndUnrecordedStartsTogether(t *testing.T) {
	results := []Result{
		pgRun("", 11*time.Millisecond),
		pgRun("", 12*time.Millisecond),
		pgRun("20261206T101500Z/1", 13*time.Millisecond),
		pgRun("20261206T101500Z/1", 14*time.Millisecond),
	}
	report := RenderLatencyReport(results, LatencyConstants{})
	for _, want := range []string{
		"4 repeat(s); median",
		"2 repeat(s) on 1 stack start(s).**",
		"2 repeat(s) did not record their stack start.",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("report lacks %q:\n%s", want, report)
		}
	}
}

// TestAggregateLatencyDoesNotFlagSharedStartsOnMongoDB: the per-start variance
// was found on PostgreSQL, and run-ordering.sh keeps one stack per invocation
// on MongoDB. Its labels are not flagged.
func TestAggregateLatencyDoesNotFlagSharedStartsOnMongoDB(t *testing.T) {
	r1 := run("mongo-kafka", 1, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond})
	r2 := run("mongo-kafka", 1, true, map[Arm]time.Duration{ArmAdapter: 11 * time.Millisecond})
	r1.StackStart, r2.StackStart = "x/1", "x/1"
	if AggregateLatency([]Result{r1, r2})[0].SharesStackStarts() {
		t.Error("SharesStackStarts = true on MongoDB")
	}
}

// TestRenderLatencyReportNamesNoStackStartsOnMongoDB: MongoDB result files
// never recorded a start and keep one stack per invocation, so a re-rendered
// report must not gain a stack-start line on them.
func TestRenderLatencyReportNamesNoStackStartsOnMongoDB(t *testing.T) {
	results := []Result{
		run("mongo-kafka", 1, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond}),
		run("mongo-kafka", 1, true, map[Arm]time.Duration{ArmAdapter: 11 * time.Millisecond}),
	}
	if report := RenderLatencyReport(results, LatencyConstants{}); strings.Contains(report, "stack start") {
		t.Errorf("the MongoDB report mentions stack starts:\n%s", report)
	}
}
