package matrix

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWriteObservedCacheLatencyResult_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	r := ObservedCacheLatencyResult{
		Config:    "mongo_cache_on",
		Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		Ops:       10,
		WarmupOps: 2,
		Arms: []ArmLatency{
			{Backend: "mongo", CacheState: "on", Arm: "exact", N: 10, P50Us: 100, P95Us: 200, P99Us: 250, MeanUs: 120},
		},
		PairedDelta: []DeltaPoint{
			{Backend: "mongo", CacheState: "on", Token: 1, ExactUs: 100, AncestorUs: 150, DeltaUs: 50},
		},
	}

	path, err := WriteObservedCacheLatencyResult(dir, r)
	if err != nil {
		t.Fatalf("WriteObservedCacheLatencyResult: %v", err)
	}
	wantPath := filepath.Join(dir, "mongo_cache_on_20260102T030405Z.json")
	if path != wantPath {
		t.Errorf("path = %q, want %q", path, wantPath)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	var got ObservedCacheLatencyResult
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Config != r.Config || got.Ops != r.Ops || got.WarmupOps != r.WarmupOps {
		t.Errorf("round-tripped scalars = %+v, want matching %+v", got, r)
	}
	if len(got.Arms) != 1 || got.Arms[0] != r.Arms[0] {
		t.Errorf("round-tripped Arms = %+v, want %+v", got.Arms, r.Arms)
	}
	if len(got.PairedDelta) != 1 || got.PairedDelta[0] != r.PairedDelta[0] {
		t.Errorf("round-tripped PairedDelta = %+v, want %+v", got.PairedDelta, r.PairedDelta)
	}
}

func TestWriteObservedCacheLatencyResult_CollisionGetsSuffixed(t *testing.T) {
	dir := t.TempDir()
	r := ObservedCacheLatencyResult{Config: "postgres_cache_off", Timestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}

	first, err := WriteObservedCacheLatencyResult(dir, r)
	if err != nil {
		t.Fatalf("first write: %v", err)
	}
	second, err := WriteObservedCacheLatencyResult(dir, r)
	if err != nil {
		t.Fatalf("second write: %v", err)
	}
	if first == second {
		t.Fatalf("both writes produced the same path %q, want the second suffixed", first)
	}
	wantSecond := filepath.Join(dir, "postgres_cache_off_20260102T030405Z-2.json")
	if second != wantSecond {
		t.Errorf("second path = %q, want %q", second, wantSecond)
	}
}
