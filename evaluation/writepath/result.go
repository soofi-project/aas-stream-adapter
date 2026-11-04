package writepath

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// Result is one harness run: the arm label, the run constants, and the sweep
// table. Amplification stays nil here — the amplification probe fills that slot with per-arm
// write-amplification counters without changing this schema.
type Result struct {
	Config    string    `json:"config"`
	Timestamp time.Time `json:"timestamp"`
	// AdapterCommit is the adapter commit the run was made at, taken from
	// CAMPAIGN_COMMIT (evaluation/compose/campaign-env.sh) when the file is
	// written. Empty in files written before the campaign recorded it.
	AdapterCommit string         `json:"adapter_commit,omitempty"`
	Ops           int            `json:"ops"`
	WarmupOps     int            `json:"warmup_ops"`
	WorkingSet    int            `json:"working_set"`
	ShellCount    int            `json:"shell_count"`
	Cells         []CellResult   `json:"cells"`
	Amplification map[string]any `json:"amplification"`
}

// cellJSON is CellResult's wire form: latencies in milliseconds, so the
// result files are readable and unit-unambiguous.
type cellJSON struct {
	Concurrency int     `json:"concurrency"`
	Ops         int     `json:"ops"`
	Errors      int     `json:"errors"`
	P50Ms       float64 `json:"p50_ms"`
	P95Ms       float64 `json:"p95_ms"`
	P99Ms       float64 `json:"p99_ms"`
	Throughput  float64 `json:"throughput_ops_per_sec"`
	DurationSec float64 `json:"duration_sec"`
}

// MarshalJSON renders the cell with millisecond latencies.
func (c CellResult) MarshalJSON() ([]byte, error) {
	return json.Marshal(cellJSON{
		Concurrency: c.Concurrency,
		Ops:         c.Ops,
		Errors:      c.Errors,
		P50Ms:       float64(c.P50) / float64(time.Millisecond),
		P95Ms:       float64(c.P95) / float64(time.Millisecond),
		P99Ms:       float64(c.P99) / float64(time.Millisecond),
		Throughput:  c.Throughput,
		DurationSec: c.Duration.Seconds(),
	})
}

// WriteResult writes r as <config>_<timestamp>.json under dir, creating the
// directory if needed, and returns the file path.
//
// When an arm is measured k times into one directory the timestamp alone is
// not unique — it has second resolution — so a taken name gets a -2, -3, …
// suffix rather than being overwritten. Silently replacing a sibling repeat
// would lower k without saying so. The name is claimed with O_EXCL rather than
// stat-then-write, so two harness processes writing the same directory cannot
// both decide a name is free.
func WriteResult(dir string, r Result) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("writepath: create results dir: %w", err)
	}
	if r.AdapterCommit == "" {
		r.AdapterCommit = os.Getenv("CAMPAIGN_COMMIT")
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", fmt.Errorf("writepath: marshal result: %w", err)
	}
	data = append(data, '\n')

	stamp := r.Timestamp.UTC().Format("20060102T150405Z")
	// Bounded: a caller that cannot claim any of these is not racing, it is
	// failing, and an unbounded search would spin on a permission error.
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
			return "", fmt.Errorf("writepath: create result file: %w", err)
		}
		if _, err := f.Write(data); err != nil {
			f.Close()
			return "", fmt.Errorf("writepath: write result: %w", err)
		}
		if err := f.Close(); err != nil {
			return "", fmt.Errorf("writepath: close result: %w", err)
		}
		return path, nil
	}
	return "", fmt.Errorf("writepath: no free result name for %s at %s after 100 tries", r.Config, stamp)
}
