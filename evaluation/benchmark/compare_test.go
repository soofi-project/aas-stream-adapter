// Comparison runner: one entry point that records the size table, runs the
// encode/decode benchmarks programmatically, and writes a paper-artifact JSON
// to BENCH_OUT (default ./results). Run with:
//
//	cd evaluation && go test ./benchmark/ -run=TestEncodingComparison -v
//
// TestEncodingComparison never populates the result's Latencies field, under
// any build tag. Publish latency is measured by a separate entry point that
// writes its own result file — TestPublishLatency in
// publish_integration_test.go, which needs -tags=integration, BENCH_RUN=1 and
// a Docker daemon for the Kafka testcontainer. So a curated results directory
// holds two kinds of file: size + encode/decode throughput from this test, and
// size + latency from that one. The aggregator in aggregate.go joins them.

package benchmark

import (
	"os"
	"testing"
	"time"
)

// TestEncodingComparison records the headline size table and runs the
// encode/decode benchmarks in-process, writing a results JSON for the paper.
// It is a *test* (not a Benchmark) so it can be invoked with a plain
// `go test -run=` and still produce a stable artifact.
func TestEncodingComparison(t *testing.T) {
	sizes := computeSizes(t)
	t.Logf("size table: %d rows", len(sizes))
	for _, s := range sizes {
		t.Logf("  %s/%s: %d bytes (overhead %.1f%%)", s.Fixture, s.Mode, s.Bytes, s.OverheadPct)
	}

	throughputs := runBenchLoop(t, sizes)

	res := Result{
		Timestamp:   time.Now(),
		Sizes:       sizes,
		Throughputs: throughputs,
	}
	outDir := os.Getenv("BENCH_OUT")
	if outDir == "" {
		outDir = "results"
	}
	path, err := WriteResult(outDir, res)
	if err != nil {
		t.Fatalf("write result: %v", err)
	}
	t.Logf("result written: %s", path)
}

// computeSizes builds the deterministic size table: one row per (fixture, mode).
// The json+blob rows carry the size overhead vs the json row for the same fixture.
func computeSizes(t *testing.T) []SizePoint {
	t.Helper()
	fixtures := AllFixtures()
	pts := make([]SizePoint, 0, len(fixtures)*2)
	for _, fix := range fixtures {
		p := fix.Envelope()
		jb, err := Encode(ModeJSON, p)
		if err != nil {
			t.Fatalf("encode json %s: %v", fix.Name, err)
		}
		bb, err := Encode(ModeJSONBlob, p)
		if err != nil {
			t.Fatalf("encode json+blob %s: %v", fix.Name, err)
		}
		overhead := float64(len(bb)-len(jb)) / float64(len(jb)) * 100.0
		pts = append(pts, SizePoint{
			Fixture: fix.Name,
			Size:    string(fix.Size),
			Mode:    string(ModeJSON),
			Bytes:   len(jb),
		})
		pts = append(pts, SizePoint{
			Fixture:     fix.Name,
			Size:        string(fix.Size),
			Mode:        string(ModeJSONBlob),
			Bytes:       len(bb),
			OverheadPct: overhead,
		})
	}
	return pts
}

// runBenchLoop runs BenchmarkEncode and BenchmarkDecode programmatically and
// collects one ThroughputPoint per (fixture, mode, stage). It uses
// testing.Benchmark so the same code path as `go test -bench` is measured.
func runBenchLoop(t *testing.T, sizes []SizePoint) []ThroughputPoint {
	t.Helper()
	fixtures := AllFixtures()
	pts := make([]ThroughputPoint, 0, len(fixtures)*2*2)

	for _, fix := range fixtures {
		fix := fix
		for _, mode := range Modes {
			mode := mode
			// Encode
			res := testing.Benchmark(func(b *testing.B) {
				p := fix.Envelope()
				wire, err := Encode(mode, p)
				if err != nil {
					b.Fatalf("encode: %v", err)
				}
				b.SetBytes(int64(len(wire)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := Encode(mode, p); err != nil {
						b.Fatalf("encode: %v", err)
					}
				}
			})
			pts = append(pts, ThroughputPoint{
				Fixture:     fix.Name,
				Size:        string(fix.Size),
				Mode:        string(mode),
				Stage:       "encode",
				NsPerOp:     float64(res.NsPerOp()),
				BytesPerOp:  res.Bytes,
				MBs:         mbPerSec(res),
				AllocsPerOp: float64(res.AllocsPerOp()),
			})

			// Decode
			p := fix.Envelope()
			wire, err := Encode(mode, p)
			if err != nil {
				t.Fatalf("seed encode: %v", err)
			}
			res = testing.Benchmark(func(b *testing.B) {
				b.SetBytes(int64(len(wire)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := Decode(mode, wire); err != nil {
						b.Fatalf("decode: %v", err)
					}
				}
			})
			pts = append(pts, ThroughputPoint{
				Fixture:     fix.Name,
				Size:        string(fix.Size),
				Mode:        string(mode),
				Stage:       "decode",
				NsPerOp:     float64(res.NsPerOp()),
				BytesPerOp:  res.Bytes,
				MBs:         mbPerSec(res),
				AllocsPerOp: float64(res.AllocsPerOp()),
			})
		}
	}
	return pts
}

// mbPerSec converts a testing.BenchmarkResult (with SetBytes set) to MB/s,
// matching what `go test -bench` prints.
func mbPerSec(r testing.BenchmarkResult) float64 {
	ns := r.NsPerOp()
	if ns == 0 {
		return 0
	}
	return float64(r.Bytes) / float64(ns) * 1e9 / (1 << 20)
}
