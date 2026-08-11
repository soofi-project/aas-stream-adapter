package benchmark

import (
	"math"
	"strings"
	"testing"
	"time"
)

// sizeRows builds the deterministic size table both entry points record.
func sizeRows() []SizePoint {
	return []SizePoint{
		{Fixture: "small-property", Size: "small", Mode: "json", Bytes: 464},
		{Fixture: "small-property", Size: "small", Mode: "json+blob", Bytes: 579, OverheadPct: 24.8},
	}
}

func throughputRun(jsonNs, blobNs float64) Result {
	return Result{
		Timestamp: time.Unix(1700000000, 0).UTC(),
		Sizes:     sizeRows(),
		Throughputs: []ThroughputPoint{
			{Fixture: "small-property", Size: "small", Mode: "json", Stage: "decode", NsPerOp: jsonNs, MBs: 10, AllocsPerOp: 5},
			{Fixture: "small-property", Size: "small", Mode: "json+blob", Stage: "decode", NsPerOp: blobNs, MBs: 8, AllocsPerOp: 9},
		},
	}
}

// latencyRun builds one run. The statistics are deliberately *not* fixed
// multiples of p50: if p95 and mean were proportional to p50 in both modes,
// every per-statistic ratio would come out the same and a test asserting them
// would pass even if the aggregator read the wrong field. Here json is
// (p50, p95, p99, mean) = (x, 3x, 4x, 1.2x) and json+blob is
// (y, 3.6y/1.1, ...) chosen so the three ratios differ from each other.
func latencyRun(jsonP50, blobP50 float64) Result {
	return Result{
		Timestamp: time.Unix(1700000000, 0).UTC(),
		Sizes:     sizeRows(),
		Latencies: []LatencyPoint{
			{Fixture: "small-property", Size: "small", Mode: "json", N: 500,
				P50Us: jsonP50, P95Us: jsonP50 * 3, P99Us: jsonP50 * 4, MeanUs: jsonP50 * 1.2},
			{Fixture: "small-property", Size: "small", Mode: "json+blob", N: 500,
				P50Us: blobP50, P95Us: blobP50 * 2, P99Us: blobP50 * 5, MeanUs: blobP50 * 1.5},
		},
	}
}

func TestAggregate_TimingCellIsMedianWithMinMaxAndRepeatCount(t *testing.T) {
	aggs, err := Aggregate([]Result{
		latencyRun(900, 1000),
		latencyRun(1100, 1000),
		latencyRun(1000, 1000),
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if len(aggs.Latencies) != 2 {
		t.Fatalf("got %d latency cells, want 2 (one per mode)", len(aggs.Latencies))
	}
	cell := aggs.Latencies[0]
	if cell.Mode != "json" {
		t.Fatalf("first cell is mode %q, want json (Modes order)", cell.Mode)
	}
	if cell.Repeats != 3 {
		t.Errorf("Repeats = %d, want 3", cell.Repeats)
	}
	if cell.P50Us.Median != 1000 || cell.P50Us.Min != 900 || cell.P50Us.Max != 1100 {
		t.Errorf("p50 spread = %+v, want median 1000 over 900–1100", cell.P50Us)
	}
	if cell.Ops != 500 {
		t.Errorf("Ops = %d, want 500", cell.Ops)
	}
	if aggs.LatencyRuns != 3 {
		t.Errorf("LatencyRuns = %d, want 3", aggs.LatencyRuns)
	}
	if aggs.ThroughputRuns != 0 {
		t.Errorf("ThroughputRuns = %d, want 0 — these runs carried no throughput table", aggs.ThroughputRuns)
	}
}

func TestAggregate_EvenRepeatCountAveragesTheMiddlePair(t *testing.T) {
	aggs, err := Aggregate([]Result{latencyRun(1000, 1), latencyRun(2000, 1)})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if got := aggs.Latencies[0].P50Us.Median; got != 1500 {
		t.Errorf("median of 1000 and 2000 = %v, want 1500", got)
	}
}

// The whole point of the per-run construction: with these three runs the
// median of the per-run ratios (2.0) and the ratio of the two medians (3.0)
// disagree, so a regression to the latter cannot pass unnoticed.
func TestAggregate_RatioIsMedianOfPerRunRatiosNotRatioOfMedians(t *testing.T) {
	aggs, err := Aggregate([]Result{
		throughputRun(100, 200),   // 2.0
		throughputRun(1000, 1200), // 1.2
		throughputRun(400, 2000),  // 5.0
	})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	if len(aggs.ThroughputRatios) != 1 {
		t.Fatalf("got %d ratio rows, want 1", len(aggs.ThroughputRatios))
	}
	r := aggs.ThroughputRatios[0]
	if r.Ratio.Median != 2.0 {
		t.Errorf("ratio median = %v, want 2.0 (median of per-run ratios); "+
			"3.0 would mean the ratio of the medians was taken", r.Ratio.Median)
	}
	if r.Ratio.Min != 1.2 || r.Ratio.Max != 5.0 {
		t.Errorf("ratio spread = %+v, want 1.2–5.0", r.Ratio)
	}
	if r.Repeats != 3 {
		t.Errorf("ratio Repeats = %d, want 3", r.Repeats)
	}
	if r.Stage != "decode" {
		t.Errorf("ratio Stage = %q, want decode", r.Stage)
	}
}

func TestAggregate_LatencyRatiosCoverP50P95AndMean(t *testing.T) {
	aggs, err := Aggregate([]Result{latencyRun(1000, 1100)})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	got := map[string]float64{}
	for _, r := range aggs.LatencyRatios {
		got[r.Stage] = r.Ratio.Median
	}
	// json is (1000, 3000, 1200), json+blob is (1100, 2200, 1650), so each
	// statistic has its own expected ratio and reading the wrong field fails.
	for stage, want := range map[string]float64{
		"p50":  1100.0 / 1000.0,
		"p95":  2200.0 / 3000.0,
		"mean": 1650.0 / 1200.0,
	} {
		if v, ok := got[stage]; !ok {
			t.Errorf("no latency ratio for %s", stage)
		} else if math.Abs(v-want) > 1e-9 {
			t.Errorf("%s ratio = %v, want %v", stage, v, want)
		}
	}
}

func TestAggregate_RunMissingOneModeContributesNoRatio(t *testing.T) {
	half := latencyRun(1000, 1100)
	half.Latencies = half.Latencies[:1] // json only
	aggs, err := Aggregate([]Result{latencyRun(1000, 1100), half})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	for _, r := range aggs.LatencyRatios {
		if r.Repeats != 1 {
			t.Errorf("%s ratio Repeats = %d, want 1 — the json-only run cannot form a pair", r.Stage, r.Repeats)
		}
	}
}

func TestAggregate_ZeroBaselineYieldsNoRatioRatherThanInfinity(t *testing.T) {
	aggs, err := Aggregate([]Result{throughputRun(0, 200)})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	r := aggs.ThroughputRatios[0]
	if r.Repeats != 0 {
		t.Errorf("Repeats = %d, want 0 — a zero baseline is not a ratio", r.Repeats)
	}
	if r.Ratio.Count != 0 {
		t.Errorf("Ratio.Count = %d, want 0", r.Ratio.Count)
	}
	if math.IsInf(r.Ratio.Median, 0) || math.IsNaN(r.Ratio.Median) {
		t.Errorf("ratio median = %v, want a finite placeholder", r.Ratio.Median)
	}
}

func TestAggregate_NaNRepeatIsDroppedInsteadOfErasingTheCell(t *testing.T) {
	bad := throughputRun(math.NaN(), math.NaN())
	aggs, err := Aggregate([]Result{throughputRun(100, 200), bad, throughputRun(300, 400)})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	cell := aggs.Throughputs[0]
	if cell.Repeats != 3 {
		t.Errorf("Repeats = %d, want 3 — the degenerate repeat still happened", cell.Repeats)
	}
	if cell.NsPerOp.Median != 200 || cell.NsPerOp.Min != 100 || cell.NsPerOp.Max != 300 {
		t.Errorf("ns/op spread = %+v, want median 200 over 100–300 with the NaN dropped", cell.NsPerOp)
	}
	// Count, not Repeats, is what the renderer must believe: the median came
	// from two runs even though three runs contributed to the cell.
	if cell.NsPerOp.Count != 2 {
		t.Errorf("NsPerOp.Count = %d, want 2 — only two finite values fed the median", cell.NsPerOp.Count)
	}
}

func TestAggregate_DivergingSizesAreAnErrorNotAMedian(t *testing.T) {
	a := latencyRun(1, 1)
	b := latencyRun(1, 1)
	b.Sizes[0].Bytes = 999
	_, err := Aggregate([]Result{a, b})
	if err == nil {
		t.Fatal("Aggregate accepted diverging wire sizes; sizes are deterministic and must fail loudly")
	}
	if !strings.Contains(err.Error(), "464") || !strings.Contains(err.Error(), "999") {
		t.Errorf("error does not name both sizes: %v", err)
	}
}

func TestAggregate_RowsAreOrderedSmallToLargeThenByMode(t *testing.T) {
	r := Result{Timestamp: time.Unix(1, 0)}
	// Deliberately in the wrong order: large first, json+blob before json.
	for _, f := range []struct{ name, size string }{
		{"large-submodel", "large"}, {"small-property", "small"}, {"medium-submodel", "medium"},
	} {
		for _, m := range []string{"json+blob", "json"} {
			r.Sizes = append(r.Sizes, SizePoint{Fixture: f.name, Size: f.size, Mode: m, Bytes: 1})
		}
	}
	aggs, err := Aggregate([]Result{r})
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	want := []string{
		"small-property/json", "small-property/json+blob",
		"medium-submodel/json", "medium-submodel/json+blob",
		"large-submodel/json", "large-submodel/json+blob",
	}
	for i, w := range want {
		if got := aggs.Sizes[i].Fixture + "/" + aggs.Sizes[i].Mode; got != w {
			t.Errorf("row %d = %s, want %s", i, got, w)
		}
	}
}
