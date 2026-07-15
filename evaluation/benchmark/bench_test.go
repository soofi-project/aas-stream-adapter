// Go micro-benchmarks (testing.B) for the two encoding modes.
//
// Run with:
//
//	cd evaluation && go test ./benchmark/ -bench=. -benchmem -benchtime=2s
//
// Each sub-benchmark is one (fixture, mode) cell. SetBytes is used so Go also
// reports MB/s for encode and decode throughput, which is the number the paper
// cites alongside the absolute message size.
//
// The benchmarks measure pure CPU/allocation cost in-process — no network,
// no Kafka. End-to-end publish latency (producer → Kafka ack) is measured
// separately by publish_integration_test.go (build tag: integration).

package benchmark

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
)

// BenchmarkEncode measures ns/op and MB/s for encoding one payload per mode
// per fixture. The first run of each cell also captures the wire size via
// b.ReportMetric so the bench output records bytes/msg alongside throughput.
func BenchmarkEncode(b *testing.B) {
	for _, fix := range AllFixtures() {
		fix := fix
		for _, mode := range Modes {
			mode := mode
			b.Run(string(fix.Size)+"/"+string(mode), func(b *testing.B) {
				p := fix.Envelope()
				wire, err := Encode(mode, p)
				if err != nil {
					b.Fatalf("Encode: %v", err)
				}
				b.SetBytes(int64(len(wire)))
				b.ReportMetric(float64(len(wire)), "bytes/msg")
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := Encode(mode, p); err != nil {
						b.Fatalf("Encode: %v", err)
					}
				}
			})
		}
	}
}

// BenchmarkDecode measures ns/op and MB/s for decoding one message value per
// mode per fixture. For ModeJSONBlob this includes the base64 decode and the
// inner JSON parse — the realistic end-to-end consumer cost.
func BenchmarkDecode(b *testing.B) {
	for _, fix := range AllFixtures() {
		fix := fix
		for _, mode := range Modes {
			mode := mode
			b.Run(string(fix.Size)+"/"+string(mode), func(b *testing.B) {
				p := fix.Envelope()
				wire, err := Encode(mode, p)
				if err != nil {
					b.Fatalf("Encode seed: %v", err)
				}
				b.SetBytes(int64(len(wire)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := Decode(mode, wire); err != nil {
						b.Fatalf("Decode: %v", err)
					}
				}
			})
		}
	}
}

// BenchmarkEncodeSizeSweep varies the Submodel element count to show how the
// two modes scale with payload size. The output is directly plottable as a
// size/throughput curve for the paper.
func BenchmarkEncodeSizeSweep(b *testing.B) {
	for _, n := range []int{0, 1, 5, 10, 25, 50, 100, 200} {
		body := SubmodelFixture(n)
		fix := Fixture{Name: "sweep", Size: FixtureSize("n" + strconv.Itoa(n)), Body: body}
		for _, mode := range Modes {
			mode := mode
			b.Run("n"+strconv.Itoa(n)+"/"+string(mode), func(b *testing.B) {
				p := fix.Envelope()
				wire, err := Encode(mode, p)
				if err != nil {
					b.Fatalf("Encode: %v", err)
				}
				b.SetBytes(int64(len(wire)))
				b.ReportMetric(float64(len(wire)), "bytes/msg")
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := Encode(mode, p); err != nil {
						b.Fatalf("Encode: %v", err)
					}
				}
			})
		}
	}
}

// TestSizesReportTable prints the headline size comparison table to test
// output and validates that the json+blob overhead is in a plausible range.
// The ~33% theoretical maximum comes from the base64 expansion of the
// payload bytes alone; on the full envelope the framing dilutes it (more so
// on tiny payloads where the fixed Blob fields weigh proportionally more),
// so the lower bound is lenient (1%). The upper bound catches encoder
// regressions that would, e.g., double-wrap or re-marshal.
func TestSizesReportTable(t *testing.T) {
	var buf bytes.Buffer
	for _, fix := range AllFixtures() {
		p := fix.Envelope()
		jb, err := Encode(ModeJSON, p)
		if err != nil {
			t.Fatalf("Encode json %s: %v", fix.Name, err)
		}
		bb, err := Encode(ModeJSONBlob, p)
		if err != nil {
			t.Fatalf("Encode json+blob %s: %v", fix.Name, err)
		}
		overhead := float64(len(bb)-len(jb)) / float64(len(jb)) * 100.0
		fmt.Fprintf(&buf, "%s\tjson=%d\tjson+blob=%d\toverhead=%.1f%%\n",
			fix.Name, len(jb), len(bb), overhead)

		// Sanity bounds: blob must add between 1% and ~80% (the framing eats
		// more on tiny payloads). Failing these would indicate an encoder
		// regression (e.g. double-wrapping) or a fixture that's no longer
		// representative.
		if overhead < 1.0 || overhead > 80.0 {
			t.Errorf("%s: json+blob overhead %.1f%% out of expected range [1, 80]", fix.Name, overhead)
		}
	}
	t.Logf("size comparison (bytes, json vs json+blob):\n%s", buf.String())
}
