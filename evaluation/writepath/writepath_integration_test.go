//go:build integration

package writepath

import (
	"os"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// TestWritePathSweep drives the write-path sweep against a RUNNING compose
// arm (bring-up per ../compose/README.md — the harness does not orchestrate
// compose). Run explicitly, e.g.:
//
//	cd evaluation && WRITEPATH_CONFIG=mongo-c0-smoke WRITEPATH_OPS=200 \
//	  WRITEPATH_WARMUP_OPS=50 WRITEPATH_CONCURRENCY=1,5 WRITEPATH_WORKINGSET=5 \
//	  go test ./writepath/ -tags=integration -v
func TestWritePathSweep(t *testing.T) {
	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.ConfigLabel == "" {
		t.Skip("WRITEPATH_CONFIG unset — set it to the arm label (e.g. mongo-c2b) to sweep a running stack")
	}

	api := matrix.NewBasyxAPI(cfg.BasyxURL)
	shellCount := waitForStableShellCount(t, api)
	t.Logf("repository ready: %d shells at %s", shellCount, cfg.BasyxURL)

	targets, err := DiscoverWorkingSet(api, cfg.WorkingSet)
	if err != nil {
		t.Fatalf("discover working set: %v", err)
	}
	t.Logf("working set: %d PATCH targets (requested %d)", len(targets), cfg.WorkingSet)

	cells, err := NewLoadGen(api, targets).RunSweep(cfg.Concurrency, cfg.WarmupOps, cfg.Ops, t.Logf)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}

	path, err := WriteResult(cfg.OutDir, Result{
		Config:     cfg.ConfigLabel,
		Timestamp:  time.Now(),
		Ops:        cfg.Ops,
		WarmupOps:  cfg.WarmupOps,
		WorkingSet: len(targets),
		ShellCount: shellCount,
		Cells:      cells,
	})
	if err != nil {
		t.Fatalf("write result: %v", err)
	}
	t.Logf("result written: %s", path)
}

// waitForStableShellCount is the readiness gate after auto-ingest: the shell
// count must be non-zero and identical across two polls taken pollInterval
// apart. With the 40k dataset the preconfig loaders ingest for a long time
// after the container reports healthy, so the deadline is generous.
func waitForStableShellCount(t *testing.T, api *matrix.BasyxAPI) int {
	t.Helper()
	const (
		pollInterval = 5 * time.Second
		deadline     = 30 * time.Minute
	)
	start := time.Now()
	prev := -1
	for {
		count, err := countShells(api)
		switch {
		case err != nil:
			t.Logf("shell count: not reachable yet (%v)", err)
			prev = -1
		case count > 0 && count == prev:
			return count
		default:
			t.Logf("shell count: %d (waiting for a stable non-zero count)", count)
			prev = count
		}
		if time.Since(start) > deadline {
			t.Fatalf("repository not ready after %v: shell count never stabilised (last %d)", deadline, prev)
		}
		time.Sleep(pollInterval)
	}
}

// countShells pages through GET /shells and counts the results.
func countShells(api *matrix.BasyxAPI) (int, error) {
	count := 0
	cursor := ""
	for {
		page, next, err := api.ListShells(1000, cursor)
		if err != nil {
			return 0, err
		}
		count += len(page)
		if next == "" || len(page) == 0 {
			return count, nil
		}
		cursor = next
	}
}
