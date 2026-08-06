package writepath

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
//	  WRITEPATH_REPORT_IN=docs/writepath-results \
//	  WRITEPATH_REPORT_OUT=docs/writepath-results.md \
//	  WRITEPATH_REPORT_DATASET="synthetic, 40000 shells (dataset seed 1)" \
//	  go test ./writepath/ -run TestRenderCuratedReport -v
//
// Paths are relative to the writepath package directory, where `go test`
// runs, so the values above resolve to evaluation/docs/. The run constants
// come from the environment because they are not derivable from the result
// JSONs, and the write-path evaluation requires them published alongside the numbers.
func TestRenderCuratedReport(t *testing.T) {
	inDir := os.Getenv("WRITEPATH_REPORT_IN")
	if inDir == "" {
		t.Skip("WRITEPATH_REPORT_IN unset — set it to the curated results directory to render the report")
	}

	results, err := LoadResults(inDir)
	if err != nil {
		t.Fatalf("load results: %v", err)
	}
	t.Logf("loaded %d result files from %s", len(results), inDir)

	constants := RunConstants{
		Dataset:         os.Getenv("WRITEPATH_REPORT_DATASET"),
		HostCPUs:        envOr("WRITEPATH_REPORT_HOST_CPUS", "24 CPUs / 31 GiB in the Docker VM; stack capped at ~12 CPUs, load generator runs on the host"),
		ContainerLimits: envOr("WRITEPATH_REPORT_LIMITS", "BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB"),
		BasyxJava:       envOr("WRITEPATH_REPORT_BASYX_JAVA", "2.0.0-milestone-10"),
		BasyxGo:         envOr("WRITEPATH_REPORT_BASYX_GO", "1.0.0-rc.6"),
		PreImageTTL:     envOr("WRITEPATH_REPORT_PREIMAGE_TTL", "expireAfterSeconds = 3600"),
		AdapterCommit:   os.Getenv("WRITEPATH_REPORT_ADAPTER_COMMIT"),
		Notes:           os.Getenv("WRITEPATH_REPORT_NOTES"),
	}

	out := envOr("WRITEPATH_REPORT_OUT", filepath.Join(inDir, "..", "writepath-results.md"))
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		t.Fatalf("create report dir: %v", err)
	}
	if err := os.WriteFile(out, []byte(RenderReport(results, constants)), 0o644); err != nil {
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
