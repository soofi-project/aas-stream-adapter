package writepath

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func cell(concurrency int, p50, p95, p99 time.Duration, throughput float64) CellResult {
	return CellResult{
		Concurrency: concurrency,
		Ops:         1000,
		P50:         p50,
		P95:         p95,
		P99:         p99,
		Throughput:  throughput,
		Duration:    time.Second,
	}
}

func TestCellResultRoundTripsThroughJSON(t *testing.T) {
	want := cell(5, 4*time.Millisecond, 9500*time.Microsecond, 12*time.Millisecond, 812.5)
	want.Errors = 0

	data, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got CellResult
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Concurrency != want.Concurrency || got.Ops != want.Ops {
		t.Errorf("concurrency/ops = %d/%d, want %d/%d", got.Concurrency, got.Ops, want.Concurrency, want.Ops)
	}
	// Millisecond floats are exact for these values, so equality is fair.
	if got.P50 != want.P50 || got.P95 != want.P95 || got.P99 != want.P99 {
		t.Errorf("latencies = %v/%v/%v, want %v/%v/%v", got.P50, got.P95, got.P99, want.P50, want.P95, want.P99)
	}
	if got.Throughput != want.Throughput {
		t.Errorf("throughput = %v, want %v", got.Throughput, want.Throughput)
	}
	if got.Duration != want.Duration {
		t.Errorf("duration = %v, want %v", got.Duration, want.Duration)
	}
}

func TestLoadResultsReadsLatenciesRatherThanZeros(t *testing.T) {
	dir := t.TempDir()
	src := Result{
		Config:     "mongo-c0",
		Timestamp:  time.Now(),
		Ops:        1000,
		WarmupOps:  200,
		WorkingSet: 100,
		ShellCount: 40000,
		Cells:      []CellResult{cell(1, 3*time.Millisecond, 5*time.Millisecond, 7*time.Millisecond, 300)},
	}
	if _, err := WriteResult(dir, src); err != nil {
		t.Fatalf("WriteResult: %v", err)
	}

	got, err := LoadResults(dir)
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("results = %d, want 1", len(got))
	}
	if got[0].Config != "mongo-c0" || got[0].ShellCount != 40000 {
		t.Errorf("result header = %+v", got[0])
	}
	if got[0].Cells[0].P50 != 3*time.Millisecond {
		t.Errorf("p50 = %v, want 3ms — the ms wire form was not decoded", got[0].Cells[0].P50)
	}
}

func TestLoadResultsRejectsMalformedFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "broken.json"), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadResults(dir); err == nil {
		t.Fatal("LoadResults accepted a malformed file")
	}
}

func TestLoadResultsRejectsResultWithoutArmLabel(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x.json"), []byte(`{"cells":[]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadResults(dir); err == nil {
		t.Fatal("LoadResults accepted a result with no config label")
	}
}

func TestLoadResultsRejectsEmptyDir(t *testing.T) {
	if _, err := LoadResults(t.TempDir()); err == nil {
		t.Fatal("LoadResults accepted an empty directory")
	}
}

// mustDeltaSpec looks a spec up by name across both spec lists. Tests address
// specs by name rather than by index so that adding a comparison cannot
// silently repoint an existing test at a different one — and it fails on a
// name present in both lists rather than picking one, since that would
// reintroduce exactly the silent repointing it exists to prevent.
func mustDeltaSpec(t *testing.T, name string) deltaSpec {
	t.Helper()
	var found []deltaSpec
	for _, specs := range [][]deltaSpec{DeltaSpecs, PostgresDeltaSpecs} {
		if spec, ok := findDeltaSpec(specs, name); ok {
			found = append(found, spec)
		}
	}
	switch len(found) {
	case 1:
		return found[0]
	case 0:
		t.Fatalf("no delta spec named %q", name)
	default:
		t.Fatalf("delta spec %q is defined in both DeltaSpecs and PostgresDeltaSpecs; a name must identify one comparison", name)
	}
	return deltaSpec{}
}

// fixture builds the four Mongo arms with latencies chosen so every delta has
// an exactly checkable value.
func fixture() []Result {
	mk := func(label string, p50, p95, p99 time.Duration, tput float64) Result {
		return Result{Config: label, Cells: []CellResult{
			cell(1, p50, p95, p99, tput),
			cell(10, p50*2, p95*2, p99*2, tput*5),
		}}
	}
	return []Result{
		mk("mongo-c0", 10*time.Millisecond, 20*time.Millisecond, 30*time.Millisecond, 100),
		mk("mongo-c1", 15*time.Millisecond, 30*time.Millisecond, 45*time.Millisecond, 80),
		mk("mongo-c2a", 11*time.Millisecond, 22*time.Millisecond, 33*time.Millisecond, 95),
		mk("mongo-c2b", 12*time.Millisecond, 24*time.Millisecond, 36*time.Millisecond, 90),
	}
}

func TestComputeDeltasC1MinusC0(t *testing.T) {
	deltas := ComputeDeltas(fixture(), mustDeltaSpec(t, "C1-C0"))
	if len(deltas) != 2 {
		t.Fatalf("deltas = %d, want 2 (one per shared concurrency level)", len(deltas))
	}
	d := deltas[0]
	if d.Concurrency != 1 {
		t.Fatalf("first delta is for N=%d, want the lowest level first", d.Concurrency)
	}
	if d.P50Delta != 5*time.Millisecond {
		t.Errorf("Δp50 = %v, want 5ms", d.P50Delta)
	}
	if d.P50Pct != 50 {
		t.Errorf("Δp50%% = %v, want 50", d.P50Pct)
	}
	if d.P95Delta != 10*time.Millisecond || d.P99Delta != 15*time.Millisecond {
		t.Errorf("Δp95/Δp99 = %v/%v, want 10ms/15ms", d.P95Delta, d.P99Delta)
	}
	// C1 sustains 80 ops/s against C0's 100 — 20% less.
	if d.ThroughputPct != -20 {
		t.Errorf("Δthroughput = %v%%, want -20", d.ThroughputPct)
	}
}

func TestComputeDeltasPreImageCostIsC2bMinusC2a(t *testing.T) {
	deltas := ComputeDeltas(fixture(), mustDeltaSpec(t, "C2b-C2a"))
	if len(deltas) == 0 {
		t.Fatal("C2b-C2a not computed")
	}
	if got := deltas[0].P50Delta; got != time.Millisecond {
		t.Errorf("Δp50 = %v, want 1ms (12ms - 11ms)", got)
	}
	if deltas[0].Arm != "mongo-c2b" || deltas[0].Baseline != "mongo-c2a" {
		t.Errorf("delta compares %s to %s, want mongo-c2b to mongo-c2a", deltas[0].Arm, deltas[0].Baseline)
	}
}

func TestComputeDeltasHeadlineIsNegativeWhenTheAdapterIsFaster(t *testing.T) {
	// C2b at 12ms against C1 at 15ms: the adapter is faster, so the delta
	// must be negative.
	spec, ok := findDeltaSpec(DeltaSpecs, "C2b-C1")
	if !ok {
		t.Fatal("DeltaSpecs has no C2b-C1")
	}
	deltas := ComputeDeltas(fixture(), spec)
	if len(deltas) == 0 {
		t.Fatal("C2b-C1 not computed")
	}
	if deltas[0].P50Delta >= 0 {
		t.Errorf("Δp50 = %v, want negative", deltas[0].P50Delta)
	}
	if deltas[0].P50Pct != -20 {
		t.Errorf("Δp50%% = %v, want -20", deltas[0].P50Pct)
	}
}

// The mechanism under test is out-of-band vs. in-band publishing. C2b-C1
// mixes that with the pre-image feature, and once pre-images turned out to
// cost throughput the mixed delta changes sign between concurrency levels.
// C2a-C1 isolates the mechanism, so the report has to carry it.
func TestDeltaSpecsIsolateTheMechanismFromThePreImageFeature(t *testing.T) {
	spec := mustDeltaSpec(t, "C2a-C1")
	if spec.Arm != "mongo-c2a" || spec.Baseline != "mongo-c1" {
		t.Fatalf("C2a-C1 compares %s to %s, want mongo-c2a to mongo-c1", spec.Arm, spec.Baseline)
	}
	deltas := ComputeDeltas(fixture(), spec)
	if len(deltas) == 0 {
		t.Fatal("C2a-C1 not computed over the fixture")
	}
	// C2a at 11ms against C1 at 15ms is -26.67%, where the C2b-C1 fixture
	// gives -20%. Pinning the value is what proves this delta reads the
	// pre-images-off arm rather than the pre-images-on one.
	if got := deltas[0].P50Delta; got != -4*time.Millisecond {
		t.Errorf("Δp50 = %v, want -4ms (11ms - 15ms)", got)
	}
	if got := deltas[0].ThroughputPct; got <= 0 {
		t.Errorf("Δthroughput = %v%%, want positive — C2a sustains 95 ops/s against C1's 80", got)
	}
}

// The paper's capture column is the adapter as deployed (pre-images on) against
// no eventing. It must come out of the renderer, not be computed by hand from
// the medians.
func TestComputeDeltasCaptureIsC2bMinusC0(t *testing.T) {
	spec := mustDeltaSpec(t, "C2b-C0")
	if spec.Arm != "mongo-c2b" || spec.Baseline != "mongo-c0" {
		t.Fatalf("C2b-C0 compares %s to %s, want mongo-c2b to mongo-c0", spec.Arm, spec.Baseline)
	}
	deltas := ComputeDeltas(fixture(), spec)
	if len(deltas) != 2 {
		t.Fatalf("deltas = %d, want 2", len(deltas))
	}
	// 12ms against 10ms is +20%, 90 ops/s against 100 is -10%.
	if deltas[0].P50Pct != 20 || deltas[0].ThroughputPct != -10 {
		t.Errorf("Δp50 = %v%%, Δthroughput = %v%%, want +20 and -10", deltas[0].P50Pct, deltas[0].ThroughputPct)
	}
	if md := RenderReport(fixture(), RunConstants{}); !strings.Contains(md, "**C2b-C0**") {
		t.Error("report has no C2b-C0 delta table")
	}
}

// The report has to carry the C2a-C1 table, not merely be able to compute it.
func TestRenderReportShowsTheMechanismDelta(t *testing.T) {
	md := RenderReport(fixture(), RunConstants{})
	if !strings.Contains(md, "**C2a-C1**") {
		t.Error("report has no C2a-C1 delta table")
	}
}

func TestComputeDeltasReturnsNothingWhenAnArmIsMissing(t *testing.T) {
	only := []Result{{Config: "mongo-c0", Cells: []CellResult{cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1)}}}
	if got := ComputeDeltas(only, mustDeltaSpec(t, "C1-C0")); got != nil {
		t.Errorf("deltas = %v, want nil when the arm under test is absent", got)
	}
}

func TestComputeDeltasSkipsConcurrencyLevelsNotInBothArms(t *testing.T) {
	results := []Result{
		{Config: "mongo-c0", Cells: []CellResult{cell(1, 10*time.Millisecond, 10*time.Millisecond, 10*time.Millisecond, 1)}},
		{Config: "mongo-c1", Cells: []CellResult{
			cell(1, 12*time.Millisecond, 12*time.Millisecond, 12*time.Millisecond, 1),
			cell(50, 90*time.Millisecond, 90*time.Millisecond, 90*time.Millisecond, 1),
		}},
	}
	deltas := ComputeDeltas(results, mustDeltaSpec(t, "C1-C0"))
	if len(deltas) != 1 || deltas[0].Concurrency != 1 {
		t.Errorf("deltas = %+v, want only N=1", deltas)
	}
}

func TestComputeDeltasDoesNotMatchSmokeLabels(t *testing.T) {
	results := []Result{
		{Config: "mongo-c0-smoke", Cells: []CellResult{cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1)}},
		{Config: "mongo-c1", Cells: []CellResult{cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1)}},
	}
	if got := ComputeDeltas(results, mustDeltaSpec(t, "C1-C0")); got != nil {
		t.Errorf("deltas = %v, want nil — mongo-c0-smoke is not mongo-c0", got)
	}
}

func TestPctChangeHandlesZeroBaseline(t *testing.T) {
	if got := pctChangeF(0, 5); got != 0 {
		t.Errorf("pctChangeF(0, 5) = %v, want 0", got)
	}
}

func TestComputePostgresDelta(t *testing.T) {
	results := []Result{
		{Config: "postgres-c0", Cells: []CellResult{cell(1, 4*time.Millisecond, 6*time.Millisecond, 8*time.Millisecond, 200)}},
		{Config: "postgres-c2", Cells: []CellResult{cell(1, 5*time.Millisecond, 7*time.Millisecond, 9*time.Millisecond, 190)}},
	}
	deltas := ComputeDeltas(results, mustDeltaSpec(t, "C2-C0"))
	if len(deltas) != 1 {
		t.Fatalf("deltas = %d, want 1", len(deltas))
	}
	if deltas[0].P50Delta != time.Millisecond {
		t.Errorf("Δp50 = %v, want 1ms", deltas[0].P50Delta)
	}
}

// The three PostgreSQL comparisons: the outbox against no eventing, the
// adapter against no eventing, and the adapter against the outbox.
func TestComputePostgresOutboxDeltas(t *testing.T) {
	results := []Result{
		{Config: "postgres-c0", Cells: []CellResult{cell(1, 4*time.Millisecond, 6*time.Millisecond, 8*time.Millisecond, 200)}},
		{Config: "postgres-c1", Cells: []CellResult{cell(1, 6*time.Millisecond, 9*time.Millisecond, 12*time.Millisecond, 160)}},
		{Config: "postgres-c2", Cells: []CellResult{cell(1, 5*time.Millisecond, 7*time.Millisecond, 9*time.Millisecond, 190)}},
	}
	for _, tc := range []struct {
		name    string
		wantP50 time.Duration
	}{
		{"Outbox-C0", 2 * time.Millisecond},
		{"C2-C0", time.Millisecond},
		{"C2-Outbox", -time.Millisecond},
	} {
		deltas := ComputeDeltas(results, mustDeltaSpec(t, tc.name))
		if len(deltas) != 1 {
			t.Fatalf("%s: deltas = %d, want 1", tc.name, len(deltas))
		}
		if deltas[0].P50Delta != tc.wantP50 {
			t.Errorf("%s: Δp50 = %v, want %v", tc.name, deltas[0].P50Delta, tc.wantP50)
		}
	}
}

// The PostgreSQL section renders all three delta tables once postgres-c1 is
// present.
func TestRenderReportPostgresOutboxDeltas(t *testing.T) {
	results := []Result{
		{Config: "postgres-c0", Cells: []CellResult{cell(1, 4*time.Millisecond, 6*time.Millisecond, 8*time.Millisecond, 200)}},
		{Config: "postgres-c1", Cells: []CellResult{cell(1, 6*time.Millisecond, 9*time.Millisecond, 12*time.Millisecond, 160)}},
		{Config: "postgres-c2", Cells: []CellResult{cell(1, 5*time.Millisecond, 7*time.Millisecond, 9*time.Millisecond, 190)}},
	}
	out := RenderReport(results, RunConstants{})
	for _, want := range []string{"Outbox-C0", "C2-C0", "C2-Outbox", "postgres-c1"} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q", want)
		}
	}
}

// C3 (outbox and adapter together, #302) adds two delta tables when present.
func TestRenderReportPostgresC3Deltas(t *testing.T) {
	results := []Result{
		{Config: "postgres-c0", Cells: []CellResult{cell(1, 4*time.Millisecond, 6*time.Millisecond, 8*time.Millisecond, 200)}},
		{Config: "postgres-c2", Cells: []CellResult{cell(1, 5*time.Millisecond, 7*time.Millisecond, 9*time.Millisecond, 190)}},
		{Config: "postgres-c3", Cells: []CellResult{cell(1, 7*time.Millisecond, 10*time.Millisecond, 13*time.Millisecond, 150)}},
	}
	out := RenderReport(results, RunConstants{})
	for _, want := range []string{"C3-C2", "C3-C0", "postgres-c3"} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if !strings.Contains(out, "**C2-Outbox** (") || !strings.Contains(out, "not computable") {
		t.Error("report does not mark C2-Outbox as not computable without postgres-c1")
	}
}

func TestRenderReportContainsTablesDeltasAndConstants(t *testing.T) {
	results := fixture()
	results[3].Amplification = map[string]any{
		"write_ops": float64(6000),
		"mongo": map[string]any{
			"preimage_count_delta": float64(6000),
			"size_bytes_delta":     float64(54_000_000),
			"bytes_per_write":      float64(9000),
			"size_known":           true,
		},
	}
	out := RenderReport(results, RunConstants{
		Dataset:     "synthetic, 40000 shells",
		HostCPUs:    "24 CPUs, stack capped at ~12",
		BasyxJava:   "2.0.0-milestone-10",
		PreImageTTL: "3600 s",
	})

	for _, want := range []string{
		"MongoDB / BaSyx Java",
		"| mongo-c0 | 1 |",
		"C2b-C1",
		"pre-image bytes",
		"2.0.0-milestone-10",
		"3600 s",
		"_not recorded_", // constants left empty must be visible as gaps
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report is missing %q\n---\n%s", want, out)
		}
	}
}

func TestRenderReportMarksUncollectedAmplification(t *testing.T) {
	out := RenderReport(fixture(), RunConstants{})
	if !strings.Contains(out, "not collected") {
		t.Error("arms without an amplification block must be marked, not omitted")
	}
}

func TestRenderReportReportsMissingArmsInsteadOfSilence(t *testing.T) {
	only := []Result{{Config: "mongo-c0", Cells: []CellResult{cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1)}}}
	out := RenderReport(only, RunConstants{})
	if !strings.Contains(out, "not computable") {
		t.Errorf("a delta with a missing arm must say so\n---\n%s", out)
	}
}

func TestRenderReportOmitsBackendsWithNoResults(t *testing.T) {
	out := RenderReport(fixture(), RunConstants{})
	if strings.Contains(out, "PostgreSQL / BaSyx Go") {
		t.Error("a backend with no results must not get an empty section")
	}
}

// TestRenderReportIgnoresNonArmLabels keeps smoke and probe runs out of the
// report even if their JSONs are left in the curated directory. They are
// already excluded from the deltas by exact-label matching; the latency table
// used to show them anyway.
func TestRenderReportIgnoresNonArmLabels(t *testing.T) {
	results := append(fixture(),
		Result{Config: "mongo-c0-smoke", Cells: []CellResult{cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1)}},
		Result{Config: "mongo-c2b-probe3", Cells: []CellResult{cell(1, time.Millisecond, time.Millisecond, time.Millisecond, 1)}},
	)
	out := RenderReport(results, RunConstants{})
	for _, unwanted := range []string{"mongo-c0-smoke", "mongo-c2b-probe3"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("report includes %q, which is not a canonical arm label", unwanted)
		}
	}
	if !strings.Contains(out, "| mongo-c0 | 1 |") {
		t.Error("filtering also removed the real arms")
	}
}
