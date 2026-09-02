package matrix

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// ArmLatency is one measured arm's publish-latency distribution: one
// (backend, cache state, registration arm) triple, reduced from its raw
// commit-to-arrival samples via percentilesUs.
type ArmLatency struct {
	Backend    string  `json:"backend"`     // "mongo" | "postgres"
	CacheState string  `json:"cache_state"` // "on" | "off"
	Arm        string  `json:"arm"`         // "exact" | "ancestor"
	N          int     `json:"n"`
	P50Us      float64 `json:"p50_us"`
	P95Us      float64 `json:"p95_us"`
	P99Us      float64 `json:"p99_us"`
	MeanUs     float64 `json:"mean_us"`
}

// DeltaPoint is one paired same-write measurement: the exact-arm and
// ancestor-arm latency for the same sequence token (both BEE_EXACT and
// BEE_ANCESTOR observe the same submodel's Prop1, so a single write produces
// one sample on each arm), plus their difference. Tighter variance than
// comparing the two arms' independent percentiles, since per-write jitter
// shared by both observations (scheduling, network) cancels out.
type DeltaPoint struct {
	Backend    string  `json:"backend"`
	CacheState string  `json:"cache_state"`
	Token      int64   `json:"token"`
	ExactUs    float64 `json:"exact_us"`
	AncestorUs float64 `json:"ancestor_us"`
	DeltaUs    float64 `json:"delta_us"` // AncestorUs - ExactUs
}

// ObservedCacheLatencyResult is one benchmark run: every measured arm plus
// the paired deltas that isolate the observed-state cache's overhead from
// per-write noise. Mirrors writepath.Result's wire form and
// collision-safe-filename discipline (see WriteObservedCacheLatencyResult).
type ObservedCacheLatencyResult struct {
	Config      string       `json:"config"` // e.g. "mongo_cache_on", "postgres_cache_off"
	Timestamp   time.Time    `json:"timestamp"`
	Ops         int          `json:"ops"`
	WarmupOps   int          `json:"warmup_ops"`
	Arms        []ArmLatency `json:"arms"`
	PairedDelta []DeltaPoint `json:"paired_delta"`
}

// WriteObservedCacheLatencyResult writes r as <config>_<timestamp>.json
// under dir, creating the directory if needed, and returns the file path.
// Mirrors writepath.WriteResult's O_EXCL collision-safe naming: repeated
// measurements of the same config land in the same directory, and the
// timestamp alone (second resolution) is not unique across them.
func WriteObservedCacheLatencyResult(dir string, r ObservedCacheLatencyResult) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("matrix: create results dir: %w", err)
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", fmt.Errorf("matrix: marshal observed-cache-latency result: %w", err)
	}
	data = append(data, '\n')

	stamp := r.Timestamp.UTC().Format("20060102T150405Z")
	for n := 1; n <= 100; n++ {
		path := filepath.Join(dir, fmt.Sprintf("%s_%s.json", r.Config, stamp))
		if n > 1 {
			path = filepath.Join(dir, fmt.Sprintf("%s_%s-%d.json", r.Config, stamp, n))
		}
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("matrix: create result file: %w", err)
		}
		if _, err := f.Write(data); err != nil {
			f.Close()
			return "", fmt.Errorf("matrix: write result: %w", err)
		}
		if err := f.Close(); err != nil {
			return "", fmt.Errorf("matrix: close result: %w", err)
		}
		return path, nil
	}
	return "", fmt.Errorf("matrix: no free result name for %s at %s after 100 tries", r.Config, stamp)
}
