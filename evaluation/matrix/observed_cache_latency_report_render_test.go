package matrix

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// fixtureObservedCacheLatencyRepeats builds three repeats of the same
// mongo/postgres × cache-on/off measurement, with deliberately varying
// percentiles so the aggregator's median/min-max folding is exercised rather
// than degenerating to a single-repeat passthrough.
func fixtureObservedCacheLatencyRepeats() []ObservedCacheLatencyResult {
	mk := func(config, backend, cacheState string, exactP50, ancestorP50, deltaMean float64, ts time.Time) ObservedCacheLatencyResult {
		return ObservedCacheLatencyResult{
			Config:    config,
			Timestamp: ts,
			Ops:       200,
			WarmupOps: 20,
			Arms: []ArmLatency{
				{Backend: backend, CacheState: cacheState, Arm: "exact", N: 200, P50Us: exactP50, P95Us: exactP50 + 100, P99Us: exactP50 + 150, MeanUs: exactP50 + 10},
				{Backend: backend, CacheState: cacheState, Arm: "ancestor", N: 200, P50Us: ancestorP50, P95Us: ancestorP50 + 200, P99Us: ancestorP50 + 300, MeanUs: ancestorP50 + 20},
			},
			PairedDelta: []DeltaPoint{
				{Backend: backend, CacheState: cacheState, Token: 1, ExactUs: exactP50, AncestorUs: exactP50 + deltaMean, DeltaUs: deltaMean},
				{Backend: backend, CacheState: cacheState, Token: 2, ExactUs: exactP50, AncestorUs: exactP50 + deltaMean, DeltaUs: deltaMean},
			},
		}
	}
	base := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	return []ObservedCacheLatencyResult{
		mk("mongo_cache_on", "mongo", "on", 800, 1200, 400, base),
		mk("mongo_cache_on", "mongo", "on", 820, 1250, 430, base.Add(time.Hour)),
		mk("mongo_cache_on", "mongo", "on", 780, 1150, 370, base.Add(2*time.Hour)),
		mk("mongo_cache_off", "mongo", "off", 790, 810, 20, base),
		mk("mongo_cache_off", "mongo", "off", 800, 815, 15, base.Add(time.Hour)),
		mk("mongo_cache_off", "mongo", "off", 785, 805, 20, base.Add(2*time.Hour)),
		mk("postgres_cache_on", "postgres", "on", 600, 950, 350, base),
		mk("postgres_cache_on", "postgres", "on", 620, 980, 360, base.Add(time.Hour)),
		mk("postgres_cache_on", "postgres", "on", 590, 930, 340, base.Add(2*time.Hour)),
		mk("postgres_cache_off", "postgres", "off", 610, 625, 15, base),
		mk("postgres_cache_off", "postgres", "off", 615, 630, 15, base.Add(time.Hour)),
		mk("postgres_cache_off", "postgres", "off", 605, 618, 13, base.Add(2*time.Hour)),
	}
}

func TestRenderObservedCacheLatencyReport_Aggregated_MatchesGolden(t *testing.T) {
	got := RenderObservedCacheLatencyAggregateReport(fixtureObservedCacheLatencyRepeats(), ObservedCacheLatencyReportConstants{
		Dataset:       "single seeded submodel, Prop1 (xs:string), BEE_EXACT (relExact) + BEE_ANCESTOR (whole-submodel, relChangeBelow)",
		AdapterCommit: "deadbeef",
	})
	goldenPath := filepath.Join("testdata", "observed-cache-latency-aggregate-report.golden.md")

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
		t.Errorf("aggregate report does not match golden %q\n--- got ---\n%s\n--- want ---\n%s", goldenPath, got, want)
	}
}

// TestRenderObservedCacheLatencyReport_Aggregated renders the curated,
// multi-repeat observed-cache-latency report from a directory of curated
// result JSONs. It needs no Docker — it only reads files — so it runs in the
// normal suite and skips unless asked:
//
//	cd evaluation && \
//	  OBSERVED_CACHE_REPORT_IN=docs/observed-cache-latency-results \
//	  OBSERVED_CACHE_REPORT_OUT=docs/observed-cache-latency-results.md \
//	  OBSERVED_CACHE_REPORT_DATASET="single seeded submodel, Prop1 (xs:string), BEE_EXACT (relExact) + BEE_ANCESTOR (whole-submodel, relChangeBelow)" \
//	  OBSERVED_CACHE_REPORT_ADAPTER_COMMIT="$(git rev-parse --short HEAD)" \
//	  OBSERVED_CACHE_REPORT_NOTES="200 ops per arm, 20-op warmup, 5 repeats, mongo via two fresh bridge processes per repeat, postgres via one ABBA-ordered invocation per repeat." \
//	  go test ./matrix/ -run TestRenderObservedCacheLatencyReport_Aggregated -v
//
// The report is generated, never hand-edited — see ordering.RenderLatencyReport's
// TestRenderLatencyReport for the same discipline and why it matters.
func TestRenderObservedCacheLatencyReport_Aggregated(t *testing.T) {
	inDir := os.Getenv("OBSERVED_CACHE_REPORT_IN")
	if inDir == "" {
		t.Skip("OBSERVED_CACHE_REPORT_IN unset — set it to the curated results directory to render the report")
	}

	results, err := LoadObservedCacheLatencyResults(inDir)
	if err != nil {
		t.Fatalf("load results: %v", err)
	}
	t.Logf("loaded %d result files from %s", len(results), inDir)

	constants := ObservedCacheLatencyReportConstants{
		Dataset:       os.Getenv("OBSERVED_CACHE_REPORT_DATASET"),
		AdapterCommit: os.Getenv("OBSERVED_CACHE_REPORT_ADAPTER_COMMIT"),
		Notes:         os.Getenv("OBSERVED_CACHE_REPORT_NOTES"),
	}

	out := envOr("OBSERVED_CACHE_REPORT_OUT", filepath.Join(inDir, "..", "observed-cache-latency-results.md"))
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		t.Fatalf("create report dir: %v", err)
	}
	if err := os.WriteFile(out, []byte(RenderObservedCacheLatencyAggregateReport(results, constants)), 0o644); err != nil {
		t.Fatalf("write report: %v", err)
	}
	t.Logf("report written: %s", out)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
