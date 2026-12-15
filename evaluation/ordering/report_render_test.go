package ordering

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRenderLatencyReport renders the commit-to-broker latency report from a
// directory of curated result JSONs. It needs no Docker — it only reads files —
// so it runs in the normal suite and skips unless asked:
//
//	cd evaluation && \
//	  ORDERING_REPORT_IN=../docs/latency-results \
//	  ORDERING_REPORT_OUT=../docs/latency-results.md \
//	  ORDERING_REPORT_DATASET="synthetic, 40000 shells / 240000 submodels (seed-snapshot 'synthetic'), probe element OrderingProbe (xs:long) on urn:synthetic:writepath:submodel:000009:00" \
//	  ORDERING_REPORT_SUBMODEL_BYTES="~8.8 kB p50 (generator default; the per-run sizes of a sweep are recorded in each result file and rendered by the size-axis table)" \
//	  ORDERING_REPORT_ADAPTER_COMMIT="$(git rev-parse --short HEAD)" \
//	  ORDERING_REPORT_NOTES="500 ops per cell, 100-op sanity gate, 15 s settle, concurrency 1 and 10, REPEATS=5 via evaluation/compose/run-ordering.sh. ..." \
//	  go test ./ordering/ -run TestRenderLatencyReport -v
//
// Paths are relative to the ordering package directory, where `go test` runs —
// hence the `../`, which is what makes them resolve to evaluation/docs/ rather
// than to evaluation/ordering/docs/. The run constants come from
// the environment because they are not derivable from the result JSONs, and a
// latency figure without the stack that produced it is not reproducible.
//
// Which is exactly why the invocation above lists *every* constant, not the
// three it takes to produce output. An unset variable renders as "_not
// recorded_" or, for the notes, as no section at all — the render still
// succeeds, so a shortened command silently ships a report that has lost the
// workload it belongs to. That has happened once. Copy the whole block.
//
// The report is generated, never hand-edited: a number corrected in the
// Markdown and not in the results would survive the next render and be wrong
// again with no trace of the correction.
func TestRenderLatencyReport(t *testing.T) {
	inDir := os.Getenv("ORDERING_REPORT_IN")
	if inDir == "" {
		t.Skip("ORDERING_REPORT_IN unset — set it to the curated results directory to render the report")
	}

	results, err := LoadResults(inDir)
	if err != nil {
		t.Fatalf("load results: %v", err)
	}
	t.Logf("loaded %d result files from %s", len(results), inDir)
	// A size-axis cell fed by two run sets (a diagnostic or a degraded arm
	// beside the curated one) has no single answer. Refuse rather than write a
	// report the published ratios would be read from.
	if conflicts := SizeAxisConflicts(results); len(conflicts) > 0 {
		t.Fatalf("the curated directory holds more than one run set per size-axis cell; keep one each:\n%s",
			strings.Join(conflicts, "\n"))
	}

	constants := LatencyConstants{
		Dataset:         os.Getenv("ORDERING_REPORT_DATASET"),
		SubmodelBytes:   os.Getenv("ORDERING_REPORT_SUBMODEL_BYTES"),
		ContainerLimits: envOr("ORDERING_REPORT_LIMITS", "BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB"),
		BasyxJava:       envOr("ORDERING_REPORT_BASYX_JAVA", "2.0.0-milestone-17"),
		BasyxGo:         envOr("ORDERING_REPORT_BASYX_GO", "1.1.6"),
		AdapterCommit:   os.Getenv("ORDERING_REPORT_ADAPTER_COMMIT"),
		Notes:           os.Getenv("ORDERING_REPORT_NOTES"),
	}

	out := envOr("ORDERING_REPORT_OUT", filepath.Join(inDir, "..", "latency-results.md"))
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		t.Fatalf("create report dir: %v", err)
	}
	if err := os.WriteFile(out, []byte(RenderLatencyReport(results, constants)), 0o644); err != nil {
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
