//go:build integration

package writepath

import (
	"context"
	"encoding/json"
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
//
// When a WRITEPATH_MONGODB_URI or WRITEPATH_POSTGRES_DSN is set, the
// corresponding amplification probe runs before and after the sweep to
// collect DB-side counters (pre-image size for MongoDB, WAL bytes for
// PostgreSQL) and attaches the result to the JSON output under the
// "amplification" key (#127).
func TestWritePathSweep(t *testing.T) {
	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.ConfigLabel == "" {
		t.Skip("WRITEPATH_CONFIG unset — set it to the arm label (e.g. mongo-c2b) to sweep a running stack")
	}

	ctx := context.Background()
	probe := newAmplificationProbe(cfg)
	if probe != nil {
		if err := probe.Before(ctx); err != nil {
			t.Fatalf("amplification probe before: %v", err)
		}
		defer func() {
			if cerr := probe.Close(ctx); cerr != nil {
				t.Logf("amplification probe close: %v", cerr)
			}
		}()
	}

	api := matrix.NewBasyxAPI(cfg.BasyxURL)
	shellCount := waitForStableShellCount(t, api)
	t.Logf("repository ready: %d shells at %s", shellCount, cfg.BasyxURL)

	var targets []Target
	// WRITEPATH_TARGETS supplies the working set as a file instead of
	// discovering it. Required at evaluation scale on MongoDB: BaSyx Java
	// cannot page GET /submodels over 240k submodels at all (it materialises
	// the whole collection, see LoadTargets). Discovery stays the default so
	// the harness remains dataset-neutral on repositories that can serve it.
	if path := os.Getenv("WRITEPATH_TARGETS"); path != "" {
		targets, err = LoadTargets(path, cfg.WorkingSet)
		if err != nil {
			t.Fatalf("load targets: %v", err)
		}
		t.Logf("working set: %d PATCH targets from %s (requested %d)", len(targets), path, cfg.WorkingSet)
	} else {
		targets, err = DiscoverWorkingSet(api, cfg.WorkingSet)
		if err != nil {
			t.Fatalf("discover working set: %v", err)
		}
		t.Logf("working set: %d PATCH targets discovered (requested %d)", len(targets), cfg.WorkingSet)
	}

	cells, err := NewLoadGen(api, targets).RunSweep(cfg.Concurrency, cfg.WarmupOps, cfg.Ops, t.Logf)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}

	result := Result{
		Config:     cfg.ConfigLabel,
		Timestamp:  time.Now(),
		Ops:        cfg.Ops,
		WarmupOps:  cfg.WarmupOps,
		WorkingSet: len(targets),
		ShellCount: shellCount,
		Cells:      cells,
	}

	if probe != nil {
		// The probe samples the database before the first warmup op and after
		// the last measured one, so its counters cover the warmup writes too.
		// The denominator must therefore include them: dividing warmup-inclusive
		// pre-image bytes by measured-only ops overstates the per-write cost by
		// the warmup ratio (at the defaults, 7200 writes over 6000 ops — 20% high).
		// Latency is unaffected; only the amplification figures are.
		totalOps := len(cells) * cfg.WarmupOps
		for _, c := range cells {
			totalOps += c.Ops
		}
		amp, err := probe.After(ctx, totalOps, sweepDuration(cells))
		if err != nil {
			t.Fatalf("amplification probe after: %v", err)
		}
		ampMap, err := structToMap(amp)
		if err != nil {
			t.Fatalf("amplification marshal: %v", err)
		}
		result.Amplification = ampMap
	}

	path, err := WriteResult(cfg.OutDir, result)
	if err != nil {
		t.Fatalf("write result: %v", err)
	}
	t.Logf("result written: %s", path)
}

// sweepDuration returns the total wall-clock duration across all cells.
func sweepDuration(cells []CellResult) time.Duration {
	var total time.Duration
	for _, c := range cells {
		total += c.Duration
	}
	return total
}

// structToMap encodes v as JSON and decodes into map[string]any for storage
// in Result.Amplification.
func structToMap(v any) (map[string]any, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return m, nil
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
