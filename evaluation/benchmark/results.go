// Result schema and writer for the encoding benchmark. Mirrors the
// writepath/result.go pattern: one JSON file per run, units unambiguous in
// the field names, written to an OutDir (default ./results).

package benchmark

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// SizePoint is one (fixture, mode) size measurement: deterministic, the mean
// and p95 are equal to the single observed value (reported as a distribution
// only for symmetry with the latency schema).
type SizePoint struct {
	Fixture string `json:"fixture"`
	Size    string `json:"size"`
	Mode    string `json:"mode"`
	Bytes   int    `json:"bytes"`
	// OverheadPct is the size increase of json+blob over json for the same
	// fixture. Populated only on the json+blob row; zero on the json row.
	OverheadPct float64 `json:"overhead_pct,omitempty"`
}

// ThroughputPoint is one (fixture, mode) encode or decode measurement from
// the testing.B run: ns/op and MB/s (computed from bytes/op via SetBytes).
type ThroughputPoint struct {
	Fixture     string  `json:"fixture"`
	Size        string  `json:"size"`
	Mode        string  `json:"mode"`
	Stage       string  `json:"stage"` // "encode" or "decode"
	NsPerOp     float64 `json:"ns_per_op"`
	BytesPerOp  int64   `json:"bytes_per_op"`
	MBs         float64 `json:"mb_per_sec"`
	AllocsPerOp float64 `json:"allocs_per_op"`
}

// LatencyPoint is one (fixture, mode) end-to-end publish latency measurement
// from the integration run against a Kafka testcontainer.
type LatencyPoint struct {
	Fixture string  `json:"fixture"`
	Size    string  `json:"size"`
	Mode    string  `json:"mode"`
	N       int     `json:"n"`
	P50Us   float64 `json:"p50_us"`
	P95Us   float64 `json:"p95_us"`
	P99Us   float64 `json:"p99_us"`
	MeanUs  float64 `json:"mean_us"`
}

// Result is one benchmark run: a timestamp, the size table, and optional
// throughput / latency tables (latency is empty when the integration test
// was not run).
type Result struct {
	Timestamp   time.Time         `json:"timestamp"`
	Sizes       []SizePoint       `json:"sizes"`
	Throughputs []ThroughputPoint `json:"throughputs,omitempty"`
	Latencies   []LatencyPoint    `json:"latencies,omitempty"`
}

// WriteResult writes r as benchmark_<timestamp>.json under dir, creating the
// directory if needed, and returns the file path.
func WriteResult(dir string, r Result) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("benchmark: create results dir: %w", err)
	}
	name := fmt.Sprintf("benchmark_%s.json", r.Timestamp.UTC().Format("20060102T150405Z"))
	path := filepath.Join(dir, name)
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", fmt.Errorf("benchmark: marshal result: %w", err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return "", fmt.Errorf("benchmark: write result: %w", err)
	}
	return path, nil
}
