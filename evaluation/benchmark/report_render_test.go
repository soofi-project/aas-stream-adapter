package benchmark

import (
	"os"
	"path/filepath"
	"testing"
)

// TestRenderCuratedReport renders the Markdown report from a directory of
// curated result JSONs. It needs no Docker — it only reads files — so it runs
// in the normal suite and skips unless asked:
//
//	cd evaluation && \
//	  BENCH_REPORT_IN=../docs/encoding-results \
//	  BENCH_REPORT_OUT=../docs/encoding-results.md \
//	  go test ./benchmark/ -run TestRenderCuratedReport -v
//
// Paths are relative to the benchmark **package** directory, where `go test`
// runs — not to the directory the command is typed in. Hence the `../`: it is
// what makes the values above resolve to evaluation/docs/. The run constants
// come from the environment because they are not derivable from the result
// JSONs.
func TestRenderCuratedReport(t *testing.T) {
	inDir := os.Getenv("BENCH_REPORT_IN")
	if inDir == "" {
		t.Skip("BENCH_REPORT_IN unset — set it to the curated results directory to render the report")
	}

	results, err := LoadResults(inDir)
	if err != nil {
		t.Fatalf("load results: %v", err)
	}
	t.Logf("loaded %d result files from %s", len(results), inDir)

	constants := ReportConstants{
		Host:   os.Getenv("BENCH_REPORT_HOST"),
		Broker: envOr("BENCH_REPORT_BROKER", "confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all"),
		Commit: os.Getenv("BENCH_REPORT_COMMIT"),
		Warmup: envOr("BENCH_REPORT_WARMUP", "50"),
		Ops:    envOr("BENCH_REPORT_OPS", "500"),
		Notes:  os.Getenv("BENCH_REPORT_NOTES"),
	}

	report, err := RenderReport(results, constants)
	if err != nil {
		t.Fatalf("render report: %v", err)
	}

	out := envOr("BENCH_REPORT_OUT", filepath.Join(inDir, "..", "encoding-results.md"))
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		t.Fatalf("create report dir: %v", err)
	}
	if err := os.WriteFile(out, []byte(report), 0o644); err != nil {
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
