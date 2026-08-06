//go:build integration

package dataset

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// TestSeedSyntheticDataset seeds the synthetic dataset into a RUNNING BaSyx
// arm (bring-up per ../compose/README.md — this never orchestrates compose).
// It is the entry point used before taking the seed-once snapshot; run it
// against the arm brought up *without* the adapter service, so the ingest
// does not flood the change stream / WAL.
//
//	cd evaluation && DATASET_SHELLS=40000 \
//	  go test ./dataset/ -tags=integration -v -timeout 0
//
// Knobs, all optional except DATASET_SHELLS (which gates the run — without it
// the test skips): DATASET_BASYX_URL (default http://localhost:8081),
// DATASET_SEED (default 1), DATASET_WORKERS (default DefaultWorkers),
// DATASET_SUBMODELS_PER_SHELL, DATASET_ELEMENTS_PER_SUBMODEL,
// DATASET_TARGET_SUBMODEL_BYTES (all default to the calibrated constants),
// DATASET_ID_PREFIX.
func TestSeedSyntheticDataset(t *testing.T) {
	shells := envInt(t, "DATASET_SHELLS", 0)
	if shells <= 0 {
		t.Skip("DATASET_SHELLS unset — set it to the shell count to seed a running stack")
	}

	baseURL := os.Getenv("DATASET_BASYX_URL")
	if baseURL == "" {
		baseURL = "http://localhost:8081"
	}

	p := DefaultParams(shells, int64(envInt(t, "DATASET_SEED", 1)))
	p.SubmodelsPerShell = envInt(t, "DATASET_SUBMODELS_PER_SHELL", p.SubmodelsPerShell)
	p.ElementsPerSubmodel = envInt(t, "DATASET_ELEMENTS_PER_SUBMODEL", p.ElementsPerSubmodel)
	p.TargetSubmodelBytes = envInt(t, "DATASET_TARGET_SUBMODEL_BYTES", p.TargetSubmodelBytes)
	if prefix := os.Getenv("DATASET_ID_PREFIX"); prefix != "" {
		p.IDPrefix = prefix
	}
	workers := envInt(t, "DATASET_WORKERS", DefaultWorkers)

	t.Logf("seeding %d shells x %d submodels (~%d B each) into %s with %d workers",
		p.Shells, p.SubmodelsPerShell, p.TargetSubmodelBytes, baseURL, workers)

	start := time.Now()
	stats, err := Seed(context.Background(), matrix.NewBasyxAPI(baseURL), p, workers)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("seed after %v (%d shells, %d submodels created): %v",
			elapsed, stats.Shells, stats.Submodels, err)
	}
	t.Logf("seeded %d shells / %d submodels in %v (%.1f shells/s)",
		stats.Shells, stats.Submodels, elapsed.Round(time.Second),
		float64(stats.Shells)/elapsed.Seconds())

}

// TestWriteSyntheticTargets emits the working set the write-path sweep should
// PATCH, without touching the repository at all. The harness cannot discover
// it at evaluation scale — BaSyx Java materialises the whole submodel
// collection on any GET /submodels — but generation is deterministic, so the
// target ids follow from the Params alone.
//
// Pass the SAME parameters the dataset was seeded with, or the targets will
// name documents that do not exist:
//
//	cd evaluation && DATASET_SHELLS=40000 DATASET_TARGETS_OUT=/path/targets.json \
//	  go test ./dataset/ -tags=integration -run TestWriteSyntheticTargets -v
//
// It carries the integration tag only to sit beside the seeding entry point;
// it needs no running stack.
func TestWriteSyntheticTargets(t *testing.T) {
	out := os.Getenv("DATASET_TARGETS_OUT")
	if out == "" {
		t.Skip("DATASET_TARGETS_OUT unset — set it to the target file path to write")
	}
	shells := envInt(t, "DATASET_SHELLS", 0)
	if shells <= 0 {
		t.Fatal("DATASET_SHELLS must be set to the shell count the dataset was seeded with")
	}

	p := DefaultParams(shells, int64(envInt(t, "DATASET_SEED", 1)))
	p.SubmodelsPerShell = envInt(t, "DATASET_SUBMODELS_PER_SHELL", p.SubmodelsPerShell)
	p.ElementsPerSubmodel = envInt(t, "DATASET_ELEMENTS_PER_SUBMODEL", p.ElementsPerSubmodel)
	if prefix := os.Getenv("DATASET_ID_PREFIX"); prefix != "" {
		p.IDPrefix = prefix
	}

	count := envInt(t, "DATASET_TARGETS_COUNT", 100)
	if err := WriteTargets(out, p, count); err != nil {
		t.Fatalf("write targets: %v", err)
	}
	t.Logf("wrote %d PATCH targets to %s", count, out)
}

func envInt(t *testing.T, key string, def int) int {
	t.Helper()
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("%s=%q: %v", key, raw, err)
	}
	return n
}
