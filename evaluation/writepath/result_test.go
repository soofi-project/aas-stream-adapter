package writepath

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteResult_FileNameAndRoundTrip(t *testing.T) {
	dir := t.TempDir()
	res := Result{
		Config:     "mongo-c0-smoke",
		Timestamp:  time.Date(2026, 7, 15, 12, 30, 45, 0, time.UTC),
		Ops:        200,
		WarmupOps:  50,
		WorkingSet: 5,
		ShellCount: 2,
		Cells: []CellResult{
			{Concurrency: 1, Ops: 200, P50: 3 * time.Millisecond, P95: 5 * time.Millisecond, P99: 9 * time.Millisecond, Throughput: 250.5},
		},
	}
	path, err := WriteResult(dir, res)
	if err != nil {
		t.Fatalf("WriteResult: %v", err)
	}
	if want := "mongo-c0-smoke_20260715T123045Z.json"; filepath.Base(path) != want {
		t.Errorf("file name = %q, want %q", filepath.Base(path), want)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read result: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if got["config"] != "mongo-c0-smoke" {
		t.Errorf("config = %v, want mongo-c0-smoke", got["config"])
	}
	// The amplification slot must exist (as null/empty) for the probe to fill.
	if _, ok := got["amplification"]; !ok {
		t.Error("result JSON has no amplification key — the probe needs the slot reserved")
	}
	cells, _ := got["cells"].([]any)
	if len(cells) != 1 {
		t.Fatalf("cells = %v, want one cell", got["cells"])
	}
	cell, _ := cells[0].(map[string]any)
	if cell["p50_ms"] != 3.0 {
		t.Errorf("p50_ms = %v, want 3", cell["p50_ms"])
	}
	if cell["throughput_ops_per_sec"] != 250.5 {
		t.Errorf("throughput_ops_per_sec = %v, want 250.5", cell["throughput_ops_per_sec"])
	}
}

// TestWriteResult_DoesNotOverwriteASameSecondResult matters once an arm is
// measured k times into one directory: the file name has second resolution, so
// without a suffix a repeat that starts in the same second as its predecessor
// would replace it and quietly reduce k.
func TestWriteResult_DoesNotOverwriteASameSecondResult(t *testing.T) {
	dir := t.TempDir()
	res := Result{Config: "mongo-c0", Timestamp: time.Date(2026, 7, 15, 12, 30, 45, 0, time.UTC)}

	first, err := WriteResult(dir, res)
	if err != nil {
		t.Fatalf("first WriteResult: %v", err)
	}
	second, err := WriteResult(dir, res)
	if err != nil {
		t.Fatalf("second WriteResult: %v", err)
	}
	if first == second {
		t.Fatalf("both repeats wrote to %s — one measurement was lost", first)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Errorf("files = %d, want 2", len(entries))
	}
}

func TestWriteResult_CreatesOutDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "results")
	if _, err := WriteResult(dir, Result{Config: "x", Timestamp: time.Now()}); err != nil {
		t.Fatalf("WriteResult into missing dir: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("out dir not created with one file: entries=%v err=%v", entries, err)
	}
	if !strings.HasPrefix(entries[0].Name(), "x_") {
		t.Errorf("file name = %q, want prefix x_", entries[0].Name())
	}
}

func TestWriteResultRecordsCampaignCommit(t *testing.T) {
	t.Setenv("CAMPAIGN_COMMIT", "abc1234")
	path, err := WriteResult(t.TempDir(), Result{Config: "c", Timestamp: time.Unix(1, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"adapter_commit": "abc1234"`) {
		t.Fatalf("commit not recorded:\n%s", data)
	}
}
