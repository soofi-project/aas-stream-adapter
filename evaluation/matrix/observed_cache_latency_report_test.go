package matrix

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func fixtureObservedCacheLatencyResult() ObservedCacheLatencyResult {
	return ObservedCacheLatencyResult{
		Config:    "mongo_cache_on",
		Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Ops:       4,
		WarmupOps: 1,
		Arms: []ArmLatency{
			{Backend: "mongo", CacheState: "on", Arm: "exact", N: 4, P50Us: 800, P95Us: 950, P99Us: 990, MeanUs: 820},
			{Backend: "mongo", CacheState: "on", Arm: "ancestor", N: 4, P50Us: 1200, P95Us: 1500, P99Us: 1600, MeanUs: 1250},
		},
		PairedDelta: []DeltaPoint{
			{Backend: "mongo", CacheState: "on", Token: 1, ExactUs: 800, AncestorUs: 1180, DeltaUs: 380},
			{Backend: "mongo", CacheState: "on", Token: 2, ExactUs: 820, AncestorUs: 1220, DeltaUs: 400},
		},
	}
}

func TestRenderObservedCacheLatencyReport_MatchesGolden(t *testing.T) {
	got := RenderObservedCacheLatencyReport(fixtureObservedCacheLatencyResult())
	goldenPath := filepath.Join("testdata", "observed-cache-latency-report.golden.md")

	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.MkdirAll(filepath.Dir(goldenPath), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(goldenPath, []byte(got), 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		t.Skip("golden file updated; rerun without UPDATE_GOLDEN=1")
	}

	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden %q: %v (run with UPDATE_GOLDEN=1 to create it)", goldenPath, err)
	}
	if got != string(want) {
		t.Errorf("report does not match golden %q\n--- got ---\n%s\n--- want ---\n%s", goldenPath, got, want)
	}
}

func TestRenderObservedCacheLatencyReport_NoPairedSamplesSaysSoInsteadOfAnEmptyTable(t *testing.T) {
	r := fixtureObservedCacheLatencyResult()
	r.PairedDelta = nil
	got := RenderObservedCacheLatencyReport(r)
	if !containsLine(got, "(no paired samples)") {
		t.Errorf("report = %q, want it to say there are no paired samples", got)
	}
}

func containsLine(s, line string) bool {
	for _, l := range splitLines(s) {
		if l == line {
			return true
		}
	}
	return false
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i, c := range s {
		if c == '\n' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}
