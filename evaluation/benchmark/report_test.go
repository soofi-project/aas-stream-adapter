package benchmark

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeResultFile(t *testing.T, dir string, r Result) string {
	t.Helper()
	path, err := WriteResult(dir, r)
	if err != nil {
		t.Fatalf("WriteResult: %v", err)
	}
	return path
}

func TestLoadResults_ReadsEveryJSONInTheDirectory(t *testing.T) {
	dir := t.TempDir()
	writeResultFile(t, dir, latencyRun(1000, 1100))
	// distinct timestamp so the filename differs
	second := latencyRun(1200, 1300)
	second.Timestamp = time.Unix(1700000001, 0).UTC()
	writeResultFile(t, dir, second)

	results, err := LoadResults(dir)
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("loaded %d results, want 2", len(results))
	}
}

func TestLoadResults_MalformedFileIsAnErrorNotASkip(t *testing.T) {
	dir := t.TempDir()
	writeResultFile(t, dir, latencyRun(1000, 1100))
	if err := os.WriteFile(filepath.Join(dir, "broken.json"), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadResults(dir); err == nil {
		t.Fatal("LoadResults skipped a malformed file; a bad run must not vanish from the report")
	}
}

func TestLoadResults_EmptyDirectoryIsAnError(t *testing.T) {
	if _, err := LoadResults(t.TempDir()); err == nil {
		t.Fatal("LoadResults accepted a directory with no results")
	}
}

func TestLoadResults_ResultWithNoTableAtAllIsRejected(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "empty.json"), []byte(`{"timestamp":"2026-08-11T00:00:00Z"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadResults(dir); err == nil {
		t.Fatal("LoadResults accepted a result carrying no sizes, throughputs or latencies")
	}
}

func renderFixture(t *testing.T, results []Result) string {
	t.Helper()
	out, err := RenderReport(results, ReportConstants{Host: "test host", Commit: "deadbee", Warmup: "50", Ops: "500"})
	if err != nil {
		t.Fatalf("RenderReport: %v", err)
	}
	return out
}

func TestRenderReport_LatencyCellCarriesKMedianAndRange(t *testing.T) {
	out := renderFixture(t, []Result{latencyRun(900, 1000), latencyRun(1100, 1000), latencyRun(1000, 1000)})

	if !strings.Contains(out, "1000 [900–1100]") {
		t.Errorf("latency cell missing median-with-range form; report was:\n%s", out)
	}
	if !strings.Contains(out, "Producer-to-broker publish latency") {
		t.Error("no publish-latency section")
	}
	if !strings.Contains(out, "| small-property | json |") {
		t.Error("no json latency row for small-property")
	}
	if !strings.Contains(out, "| small-property | json+blob |") {
		t.Error("no json+blob latency row for small-property")
	}
}

func TestRenderReport_SingleRepeatPrintsBareValueNotAZeroWidthRange(t *testing.T) {
	out := renderFixture(t, []Result{latencyRun(1000, 1100)})
	if strings.Contains(out, "[1000–1000]") {
		t.Errorf("k = 1 cell printed a zero-width range, which reads as measured dispersion:\n%s", out)
	}
}

func TestRenderReport_SizesAreExactAndCarryTheOverhead(t *testing.T) {
	out := renderFixture(t, []Result{latencyRun(1000, 1100)})
	if !strings.Contains(out, "| small-property | json | 490 | — | 1 |") {
		t.Errorf("json size row missing or not exact:\n%s", out)
	}
	if !strings.Contains(out, "| small-property | json+blob | 605 | +23.5% | 1 |") {
		t.Errorf("json+blob size row missing its overhead:\n%s", out)
	}
}

func TestRenderReport_ProtocolStatesTheInterleavingAndTheRunCounts(t *testing.T) {
	out := renderFixture(t, []Result{latencyRun(1000, 1100), throughputRun(100, 200)})
	for _, want := range []string{
		"## Protocol",
		"interleaved",
		"1 carrying publish latency",
		"1 carrying encode/decode throughput",
		"Sizes are exact",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("protocol note missing %q:\n%s", want, out)
		}
	}
}

func TestRenderReport_ProtocolCountsTheInterleavedModesFromModes(t *testing.T) {
	out := renderFixture(t, []Result{latencyRun(1000, 1100), throughputRun(100, 200)})
	want := fmt.Sprintf("The %d publish-latency modes are measured interleaved", len(Modes))
	if !strings.Contains(out, want) {
		t.Errorf("protocol note does not count the modes as %q:\n%s", want, out)
	}
	if strings.Contains(out, "The two publish-latency modes") && len(Modes) != 2 {
		t.Errorf("protocol note still says two modes while Modes holds %d:\n%s", len(Modes), out)
	}
}

func TestRenderReport_RatioNoteClaimsNoScatterMagnitude(t *testing.T) {
	// The report is rendered on any host, so its fixed text must not state how
	// far the absolute ns/op figures scatter: on a quiet host they stay within a
	// few percent.
	out := renderFixture(t, []Result{latencyRun(1000, 1100), throughputRun(100, 200)})
	if strings.Contains(out, "tens of percent") {
		t.Errorf("ratio note asserts a scatter magnitude:\n%s", out)
	}
	if !strings.Contains(out, "can scatter between runs") {
		t.Errorf("ratio note lost the reason for per-run ratios:\n%s", out)
	}
}

func TestRenderReport_MissingLatencyTableSaysSoInsteadOfRenderingNothing(t *testing.T) {
	out := renderFixture(t, []Result{throughputRun(100, 200)})
	if !strings.Contains(out, "BENCH_RUN=1") {
		t.Errorf("empty latency section does not name the cause:\n%s", out)
	}
}

func TestRenderReport_UncomputableRatioRendersAsNoDataNotAsZero(t *testing.T) {
	// A zero baseline yields no per-run ratio at all. Rendering the resulting
	// zero value would read as "json+blob is infinitely faster".
	out := renderFixture(t, []Result{throughputRun(0, 200)})
	if strings.Contains(out, "| 0.000 |") {
		t.Errorf("uncomputable ratio rendered as a measured 0.000:\n%s", out)
	}
	if !strings.Contains(out, "| small-property | decode | 0 | — |") {
		t.Errorf("uncomputable ratio row missing its em-dash placeholder:\n%s", out)
	}
}

func TestRenderReport_StatisticReducedFromFewerRepeatsStillShowsItsOwnRange(t *testing.T) {
	// Three runs contribute to the cell but one is degenerate, so the median
	// rests on two values. The row's k says 3; the cell must still print the
	// range of the two that existed rather than pretending to three.
	out := renderFixture(t, []Result{throughputRun(100, 200), throughputRun(math.NaN(), math.NaN()), throughputRun(300, 400)})
	if !strings.Contains(out, "200 [100–300]") {
		t.Errorf("cell with a dropped repeat did not render its surviving range:\n%s", out)
	}
}

func TestRenderReport_DivergingSizesFailTheRenderRatherThanPublishAMedian(t *testing.T) {
	a := latencyRun(1, 1)
	b := latencyRun(1, 1)
	b.Sizes[0].Bytes = 999
	if _, err := RenderReport([]Result{a, b}, ReportConstants{}); err == nil {
		t.Fatal("RenderReport rendered a report from incompatible size rows")
	}
}
