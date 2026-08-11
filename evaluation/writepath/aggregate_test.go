package writepath

import (
	"math"
	"strings"
	"testing"
	"time"
)

// repeats builds k results for one arm label, each with a single N=1 cell whose
// p50 is the corresponding element of p50s. The other latencies track p50 so a
// test only has to reason about one series.
func repeats(label string, p50s []time.Duration, tputs []float64) []Result {
	var out []Result
	for i, p := range p50s {
		out = append(out, Result{Config: label, Cells: []CellResult{
			cell(1, p, p*2, p*3, tputs[i]),
		}})
	}
	return out
}

func TestAggregateGroupsRepeatsOfTheSameArm(t *testing.T) {
	results := repeats("mongo-c0",
		[]time.Duration{10 * time.Millisecond, 12 * time.Millisecond, 11 * time.Millisecond},
		[]float64{100, 90, 95})

	aggs := Aggregate(results)
	if len(aggs) != 1 {
		t.Fatalf("aggregates = %d, want 1 — the three repeats are one arm", len(aggs))
	}
	if aggs[0].Repeats != 3 {
		t.Errorf("Repeats = %d, want 3", aggs[0].Repeats)
	}
	if len(aggs[0].Cells) != 1 {
		t.Fatalf("cells = %d, want 1", len(aggs[0].Cells))
	}
	c := aggs[0].Cells[0]
	if c.Repeats != 3 {
		t.Errorf("cell Repeats = %d, want 3", c.Repeats)
	}
	if c.P50.Median != 11*time.Millisecond {
		t.Errorf("median p50 = %v, want 11ms", c.P50.Median)
	}
	if c.P50.Min != 10*time.Millisecond || c.P50.Max != 12*time.Millisecond {
		t.Errorf("p50 spread = %v–%v, want 10ms–12ms", c.P50.Min, c.P50.Max)
	}
	if c.Throughput.Median != 95 {
		t.Errorf("median throughput = %v, want 95", c.Throughput.Median)
	}
	if c.Throughput.Min != 90 || c.Throughput.Max != 100 {
		t.Errorf("throughput spread = %v–%v, want 90–100", c.Throughput.Min, c.Throughput.Max)
	}
}

// TestAggregateMedianOfEvenCountAveragesTheMiddlePair pins the even-k
// convention, since k=4 is a plausible run (one repeat aborted).
func TestAggregateMedianOfEvenCountAveragesTheMiddlePair(t *testing.T) {
	results := repeats("mongo-c0",
		[]time.Duration{10 * time.Millisecond, 12 * time.Millisecond, 14 * time.Millisecond, 20 * time.Millisecond},
		[]float64{100, 90, 80, 70})

	c := Aggregate(results)[0].Cells[0]
	if c.P50.Median != 13*time.Millisecond {
		t.Errorf("median p50 = %v, want 13ms (mean of 12 and 14)", c.P50.Median)
	}
	if c.Throughput.Median != 85 {
		t.Errorf("median throughput = %v, want 85 (mean of 80 and 90)", c.Throughput.Median)
	}
}

// TestAggregateDropsNaNThroughput guards the sort: NaN orders ahead of every
// real value, so an unfiltered NaN would become Min and then propagate through
// the median, erasing a cell because one repeat degenerated.
func TestAggregateDropsNaNThroughput(t *testing.T) {
	results := repeats("mongo-c0",
		[]time.Duration{10 * time.Millisecond, 10 * time.Millisecond},
		[]float64{math.NaN(), 100})

	got := Aggregate(results)[0].Cells[0].Throughput
	if math.IsNaN(got.Median) || math.IsNaN(got.Min) || math.IsNaN(got.Max) {
		t.Fatalf("NaN reached the spread: %+v", got)
	}
	if got.Median != 100 || got.Min != 100 || got.Max != 100 {
		t.Errorf("throughput = %+v, want the single real value 100", got)
	}
}

func TestAggregateSumsErrorsAcrossRepeats(t *testing.T) {
	results := repeats("mongo-c0",
		[]time.Duration{10 * time.Millisecond, 10 * time.Millisecond},
		[]float64{100, 100})
	results[0].Cells[0].Errors = 2
	results[1].Cells[0].Errors = 3

	if got := Aggregate(results)[0].Cells[0].Errors; got != 5 {
		t.Errorf("errors = %d, want 5 — an error in any repeat must stay visible", got)
	}
}

// TestAggregateTracksPerCellRepeatCount covers a result directory whose files
// do not all cover the same concurrency levels: each level aggregates over the
// files that actually reached it, and the k column reflects that per row.
func TestAggregateTracksPerCellRepeatCount(t *testing.T) {
	results := []Result{
		{Config: "mongo-c0", Cells: []CellResult{
			cell(1, 10*time.Millisecond, 10*time.Millisecond, 10*time.Millisecond, 100),
			cell(10, 20*time.Millisecond, 20*time.Millisecond, 20*time.Millisecond, 200),
		}},
		{Config: "mongo-c0", Cells: []CellResult{
			cell(1, 12*time.Millisecond, 12*time.Millisecond, 12*time.Millisecond, 110),
		}},
	}
	aggs := Aggregate(results)
	if len(aggs[0].Cells) != 2 {
		t.Fatalf("cells = %d, want 2", len(aggs[0].Cells))
	}
	byN := map[int]CellAggregate{}
	for _, c := range aggs[0].Cells {
		byN[c.Concurrency] = c
	}
	if byN[1].Repeats != 2 {
		t.Errorf("N=1 repeats = %d, want 2", byN[1].Repeats)
	}
	if byN[10].Repeats != 1 {
		t.Errorf("N=10 repeats = %d, want 1 — only one repeat reached that level", byN[10].Repeats)
	}
}

func TestAggregateSortsCellsByConcurrency(t *testing.T) {
	results := []Result{{Config: "mongo-c0", Cells: []CellResult{
		cell(50, time.Millisecond, time.Millisecond, time.Millisecond, 1),
		cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1),
		cell(10, time.Millisecond, time.Millisecond, time.Millisecond, 1),
	}}}
	got := Aggregate(results)[0].Cells
	for i, wantN := range []int{1, 10, 50} {
		if got[i].Concurrency != wantN {
			t.Fatalf("cell %d is N=%d, want N=%d", i, got[i].Concurrency, wantN)
		}
	}
}

func TestAggregateTakesAmplificationFromTheFirstRepeatThatHasIt(t *testing.T) {
	results := repeats("mongo-c0",
		[]time.Duration{10 * time.Millisecond, 10 * time.Millisecond},
		[]float64{100, 100})
	results[1].Amplification = map[string]any{"write_ops": float64(6000)}

	agg := Aggregate(results)[0]
	if agg.Amplification == nil {
		t.Fatal("amplification block from a later repeat was dropped")
	}
	if intFrom(agg.Amplification["write_ops"]) != 6000 {
		t.Errorf("write_ops = %d, want 6000", intFrom(agg.Amplification["write_ops"]))
	}
}

// TestComputeDeltasUsesMediansAcrossRepeats is the core of the change: a single
// unlucky repeat must not move the delta the way it did when each arm was
// measured once. The c0 arm carries a 40 ms tail outlier in one of three
// repeats; the median stays 10 ms, so Δp50 is driven by the other two.
func TestComputeDeltasUsesMediansAcrossRepeats(t *testing.T) {
	var results []Result
	results = append(results, repeats("mongo-c0",
		[]time.Duration{10 * time.Millisecond, 40 * time.Millisecond, 10 * time.Millisecond},
		[]float64{100, 100, 100})...)
	results = append(results, repeats("mongo-c1",
		[]time.Duration{15 * time.Millisecond, 15 * time.Millisecond, 15 * time.Millisecond},
		[]float64{80, 80, 80})...)

	deltas := ComputeDeltas(results, mustDeltaSpec(t, "C1-C0"))
	if len(deltas) != 1 {
		t.Fatalf("deltas = %d, want 1", len(deltas))
	}
	if deltas[0].P50Delta != 5*time.Millisecond {
		t.Errorf("Δp50 = %v, want 5ms — the outlier repeat must not enter the median", deltas[0].P50Delta)
	}
	if deltas[0].P50Pct != 50 {
		t.Errorf("Δp50%% = %v, want 50", deltas[0].P50Pct)
	}
}

func TestRenderReportShowsRepeatCountAndSpread(t *testing.T) {
	var results []Result
	for _, label := range []string{"mongo-c0", "mongo-c1", "mongo-c2a", "mongo-c2b"} {
		results = append(results, repeats(label,
			[]time.Duration{10 * time.Millisecond, 12 * time.Millisecond, 11 * time.Millisecond},
			[]float64{100, 90, 95})...)
	}
	out := RenderReport(results, RunConstants{})

	if !strings.Contains(out, "| k |") {
		t.Errorf("sweep table has no repeat-count column\n---\n%s", out)
	}
	// Median 11.00 with the 10–12 spread beside it.
	if !strings.Contains(out, "11.00 [10.00–12.00]") {
		t.Errorf("sweep table does not show median with min–max spread\n---\n%s", out)
	}
	for _, want := range []string{"median of 3 repeats", "k = 3"} {
		if !strings.Contains(out, want) {
			t.Errorf("prose note is missing %q\n---\n%s", want, out)
		}
	}
}

// TestRenderReportOmitsSpreadForSingleRuns keeps the older single-run result
// sets readable: a zero-width spread is noise, and its absence is the signal
// that the cell has no dispersion behind it.
func TestRenderReportOmitsSpreadForSingleRuns(t *testing.T) {
	out := RenderReport(fixture(), RunConstants{})
	if strings.Contains(out, "[10.00–10.00]") {
		t.Errorf("single-run cells must not render a zero-width spread\n---\n%s", out)
	}
	if !strings.Contains(out, "| mongo-c0 | 1 | 1 |") {
		t.Errorf("single-run sweep row missing or malformed\n---\n%s", out)
	}
}

// TestRenderReportDoesNotDropExtraResultsForOneArm is the regression guard for
// the bug this task exists to fix: a second result file for an arm used to be
// dropped on the floor by the first-match lookup.
func TestRenderReportDoesNotDropExtraResultsForOneArm(t *testing.T) {
	results := append(fixture(), Result{Config: "mongo-c0", Cells: []CellResult{
		cell(1, 30*time.Millisecond, 30*time.Millisecond, 30*time.Millisecond, 50),
		cell(10, 30*time.Millisecond, 30*time.Millisecond, 30*time.Millisecond, 50),
	}})
	out := RenderReport(results, RunConstants{})
	if !strings.Contains(out, "| mongo-c0 | 1 | 2 |") {
		t.Errorf("the second mongo-c0 result was ignored — k should be 2\n---\n%s", out)
	}
}
