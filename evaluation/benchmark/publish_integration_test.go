//go:build integration

// End-to-end publish-latency benchmark against a real Kafka broker
// (testcontainers). Measures the producer side of the wire-format cost
// difference: encode + network write + broker ack, per mode, per fixture.
//
// Run with:
//
//	cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
//	  go test ./benchmark/ -tags=integration -run=TestPublishLatency -v
//
// or as a benchmark:
//
//	cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
//	  go test ./benchmark/ -tags=integration -bench=BenchmarkPublishLatency -benchtime=10x
//
// The development notes' entry on ryuk applies: on Rancher Desktop / WSL the ryuk
// reaper fails to start, so TESTCONTAINERS_RYUK_DISABLED=true is required.
// Per-test t.Cleanup still tears down the containers it started.

package benchmark

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
)

// kafkaEnv bundles a live testcontainer Kafka broker.
type kafkaEnv struct {
	brokers string
	c       *tckafka.KafkaContainer
}

// startKafka boots a single-broker Kafka testcontainer, cleaned up via t.Cleanup.
func startKafka(ctx context.Context, t testing.TB) kafkaEnv {
	t.Helper()
	// Match the image used by the matrix harness (integration_harness_test.go)
	// so the eval module doesn't pull a second Kafka flavour.
	c, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("benchmark: start kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("benchmark: terminate kafka: %v", err)
		}
	})
	brokers, err := c.Brokers(ctx)
	if err != nil {
		t.Fatalf("benchmark: kafka brokers: %v", err)
	}
	if len(brokers) == 0 {
		t.Fatal("benchmark: kafka returned no brokers")
	}
	return kafkaEnv{brokers: brokers[0], c: c}
}

// newWriter creates a kafka-go Writer configured like the adapter's publisher
// (RequiredAcks=all, AllowAutoTopicCreation, hash balancer over the entity id).
func newWriter(brokers, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
		Async:                  false,
	}
}

// publishOnce encodes the payload for mode and writes a single message,
// returning the producer-side latency (encode + write + ack).
func publishOnce(ctx context.Context, w *kafka.Writer, mode Mode, p Payload, key string) (time.Duration, error) {
	start := time.Now()
	value, err := Encode(mode, p)
	if err != nil {
		return 0, fmt.Errorf("encode: %w", err)
	}
	if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(key), Value: value}); err != nil {
		return 0, fmt.Errorf("write: %w", err)
	}
	return time.Since(start), nil
}

// measurePublishLatency warms up the broker connection and then records n
// publish latencies for one (fixture, mode) cell, returning the percentiles.
func measurePublishLatency(ctx context.Context, t testing.TB, brokers string, fix Fixture, mode Mode, warmup, n int) LatencyPoint {
	t.Helper()
	topic := fmt.Sprintf("bench-%s-%s", string(mode), strconv.Itoa(int(time.Now().UnixNano())))
	w := newWriter(brokers, topic)
	defer func() {
		if err := w.Close(); err != nil {
			t.Logf("close writer: %v", err)
		}
	}()

	p := fix.Envelope()
	key := "urn:submodel:bench:1"

	// Warmup: amortise connection / metadata / topic-creation cost out of the
	// measured window, mirroring the writepath harness's warmup phase.
	for i := 0; i < warmup; i++ {
		if _, err := publishOnce(ctx, w, mode, p, key); err != nil {
			t.Fatalf("warmup publish %s/%s: %v", fix.Name, mode, err)
		}
	}

	latencies := make([]time.Duration, 0, n)
	for i := 0; i < n; i++ {
		d, err := publishOnce(ctx, w, mode, p, key)
		if err != nil {
			t.Fatalf("measured publish %s/%s op %d: %v", fix.Name, mode, i, err)
		}
		latencies = append(latencies, d)
	}

	return summarizeLatency(fix, mode, latencies)
}

// summarizeLatency computes mean + nearest-rank p50/p95/p99 of the recorded
// latencies. Mirrors evaluation/writepath/stats.go's nearest-rank method so
// the percentile definitions are consistent across the paper.
func summarizeLatency(fix Fixture, mode Mode, latencies []time.Duration) LatencyPoint {
	if len(latencies) == 0 {
		return LatencyPoint{Fixture: fix.Name, Size: string(fix.Size), Mode: string(mode)}
	}
	// slices.Clone + slices.Sort, matching evaluation/writepath/stats.go.
	sorted := slices.Clone(latencies)
	slices.Sort(sorted)

	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	mean := sum / time.Duration(len(sorted))
	us := func(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }
	return LatencyPoint{
		Fixture: fix.Name,
		Size:    string(fix.Size),
		Mode:    string(mode),
		N:       len(sorted),
		P50Us:   us(nearestRank(sorted, 50)),
		P95Us:   us(nearestRank(sorted, 95)),
		P99Us:   us(nearestRank(sorted, 99)),
		MeanUs:  us(mean),
	}
}

// nearestRank picks the p-th percentile from an already-sorted slice using
// the nearest-rank method: the value at index ceil(p/100*n) - 1.
func nearestRank(sorted []time.Duration, p int) time.Duration {
	rank := (p*len(sorted) + 99) / 100
	return sorted[rank-1]
}

// TestPublishLatency measures end-to-end publish latency (producer → Kafka
// ack) per fixture per mode against a testcontainer Kafka broker, then writes
// a results JSON combining size + latency. Skipped unless BENCH_RUN=1 is set
// (container-heavy; opt-in like WRITEPATH_CONFIG).
func TestPublishLatency(t *testing.T) {
	if os.Getenv("BENCH_RUN") == "" {
		t.Skip("BENCH_RUN unset — set BENCH_RUN=1 to run the Kafka publish-latency benchmark")
	}
	ctx := context.Background()
	env := startKafka(ctx, t)

	warmup := envInt("BENCH_WARMUP", 50)
	ops := envInt("BENCH_OPS", 500)

	sizes := computeSizes(t)
	latencies := make([]LatencyPoint, 0, len(AllFixtures())*2)
	for _, fix := range AllFixtures() {
		fix := fix
		for _, mode := range Modes {
			mode := mode
			pt := measurePublishLatency(ctx, t, env.brokers, fix, mode, warmup, ops)
			t.Logf("%s/%s: n=%d p50=%.0fµs p95=%.0fµs p99=%.0fµs mean=%.0fµs",
				fix.Name, mode, pt.N, pt.P50Us, pt.P95Us, pt.P99Us, pt.MeanUs)
			latencies = append(latencies, pt)
		}
	}

	outDir := os.Getenv("BENCH_OUT")
	if outDir == "" {
		outDir = "results"
	}
	path, err := WriteResult(outDir, Result{
		Timestamp: time.Now(),
		Sizes:     sizes,
		Latencies: latencies,
	})
	if err != nil {
		t.Fatalf("write result: %v", err)
	}
	t.Logf("result written: %s", path)
}

// BenchmarkPublishLatency is the testing.B entry point for publish latency.
// One sub-benchmark per (fixture, mode); each op is one publish with ack.
// Run with -benchtime=Nx to fix the per-cell op count.
func BenchmarkPublishLatency(b *testing.B) {
	ctx := context.Background()
	env := startKafka(ctx, b)

	for _, fix := range AllFixtures() {
		fix := fix
		for _, mode := range Modes {
			mode := mode
			b.Run(string(fix.Size)+"/"+string(mode), func(b *testing.B) {
				// b.Name() contains '/' separators (sub-benchmark path) which
				// are illegal in Kafka topic names — sanitize to '-'.
				topicSafe := strings.ReplaceAll(b.Name(), "/", "-")
				topic := fmt.Sprintf("bench-%s", topicSafe)
				w := newWriter(env.brokers, topic)
				defer w.Close()
				p := fix.Envelope()
				key := "urn:submodel:bench:1"
				// one warmup to amortise topic creation
				if _, err := publishOnce(ctx, w, mode, p, key); err != nil {
					b.Fatalf("warmup: %v", err)
				}
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := publishOnce(ctx, w, mode, p, key); err != nil {
						b.Fatalf("publish: %v", err)
					}
				}
			})
		}
	}
}

// envInt reads a non-negative int from the named env var, falling back to def.
func envInt(name string, def int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return def
	}
	return n
}
