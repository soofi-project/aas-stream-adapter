//go:build integration

// End-to-end publish-latency benchmark against a real Kafka broker
// (testcontainers). Measures the producer side of the wire-format cost
// difference: encode + network write + broker ack, per mode, per fixture.
//
// Run with:
//
//	cd evaluation && BENCH_RUN=1 TESTCONTAINERS_RYUK_DISABLED=true \
//	  go test ./benchmark/ -tags=integration -run=TestPublishLatency -v
//
// BENCH_RUN=1 is not optional: TestPublishLatency skips without it, and a
// skip still reports PASS. Omitting it is why this benchmark went unrun long
// enough for the docs to list a metric no result file carried.
//
// or as a benchmark (BenchmarkPublishLatency has no BENCH_RUN gate — -bench
// already selects it explicitly):
//
//	cd evaluation && TESTCONTAINERS_RYUK_DISABLED=true \
//	  go test ./benchmark/ -tags=integration -bench=BenchmarkPublishLatency -benchtime=10x
//
// On Rancher Desktop / WSL the Testcontainers ryuk reaper fails to start, so TESTCONTAINERS_RYUK_DISABLED=true is required.
// Per-test t.Cleanup still tears down the containers it started.

package benchmark

import (
	"context"
	"fmt"
	"net"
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
// (RequiredAcks=all, BatchSize=1, hash balancer over the entity id).
//
// BatchSize=1 is what makes the measurement about the broker. The adapter sets
// it (internal/sink/kafka/publisher.go) for the same reason the benchmark
// needs it: the pipeline publishes one event per WriteMessages, and under the
// kafka-go defaults (BatchSize=100, BatchTimeout=1s) a lone message waits out
// the full batch timeout. Without it every latency here is ~1 s of client-side
// timer, identical in both modes for reasons that have nothing to do with the
// wire format.
func newWriter(brokers, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		BatchSize:              1,
		BatchBytes:             10 << 20, // the adapter's SINK_KAFKA_MAX_MESSAGE_BYTES default
		AllowAutoTopicCreation: true,
		Async:                  false,
	}
}

// createTopic creates topic and blocks until the broker reports a leader for
// it.
//
// AllowAutoTopicCreation is not enough on its own: the broker creates the
// topic asynchronously in response to the producer's metadata request, so the
// first WriteMessages races it and fails with UnknownTopicOrPartition. Relying
// on auto-creation would also drag topic creation into the warm-up window of
// whichever mode happens to publish first, which is precisely the kind of
// asymmetry the interleaving exists to remove.
func createTopic(ctx context.Context, t testing.TB, brokers, topic string) {
	t.Helper()
	conn, err := kafka.DialContext(ctx, "tcp", brokers)
	if err != nil {
		t.Fatalf("benchmark: dial broker: %v", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		t.Fatalf("benchmark: read controller: %v", err)
	}
	ctrlConn, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		t.Fatalf("benchmark: dial controller: %v", err)
	}
	defer ctrlConn.Close()
	if err := ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	}); err != nil {
		t.Fatalf("benchmark: create topic %s: %v", topic, err)
	}

	// Wait for an actual leader, not merely for the topic to appear in
	// metadata. kafka-go resolves Partition.Leader through its broker map, and
	// a partition still awaiting election carries Leader = -1, which misses the
	// map and yields the zero Broker{ID: 0, Host: ""}. Testing Leader.ID >= 0
	// is therefore always true and waits for nothing; the empty Host is the
	// unambiguous signal.
	deadline := time.Now().Add(30 * time.Second)
	for {
		parts, err := conn.ReadPartitions(topic)
		if err == nil && len(parts) > 0 && parts[0].Leader.Host != "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("benchmark: topic %s has no leader after 30s (last error: %v)", topic, err)
		}
		time.Sleep(100 * time.Millisecond)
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

// measurePublishLatencyPair measures every mode of one fixture in a single
// interleaved pass and returns one LatencyPoint per mode, in Modes order.
//
// Measuring the modes one after another biases the comparison: with a
// `for fixture { for mode }` nest, json is always measured first and any drift
// over the run — broker warm-up, host load — lands systematically on
// json+blob. The expected finding here is *no* difference between the modes,
// which is exactly the case where a systematic order effect manufactures a
// false signal. So both modes publish inside the same iteration, against the
// same broker state, and the order within the pair alternates on odd
// iterations so neither mode holds a fixed position even within a pair.
func measurePublishLatencyPair(ctx context.Context, t testing.TB, brokers string, fix Fixture, warmup, n int) []LatencyPoint {
	t.Helper()
	stamp := strconv.Itoa(int(time.Now().UnixNano()))
	writers := make([]*kafka.Writer, len(Modes))
	for i, mode := range Modes {
		topic := fmt.Sprintf("bench-%s-%s", topicSafe(string(mode)), stamp)
		createTopic(ctx, t, brokers, topic)
		w := newWriter(brokers, topic)
		writers[i] = w
		defer func() {
			if err := w.Close(); err != nil {
				t.Logf("close writer: %v", err)
			}
		}()
	}

	p := fix.Envelope()
	key := "urn:submodel:bench:1"

	// order returns the mode indices to publish in for iteration i: the plain
	// order on even iterations, reversed on odd ones. Over two iterations
	// mode j sits at positions j and len(Modes)-1-j, so every mode has the same
	// mean position and a drift that is linear within an iteration cancels. With
	// an odd number of modes the middle one would always sit in the middle slot.
	order := func(i int) []int {
		idx := make([]int, len(Modes))
		for j := range idx {
			if i%2 == 0 {
				idx[j] = j
			} else {
				idx[j] = len(Modes) - 1 - j
			}
		}
		return idx
	}

	// Warmup: amortise connection / metadata / topic-creation cost out of the
	// measured window, mirroring the writepath harness's warmup phase. It runs
	// in the same interleaved pattern as the measured phase so both writers
	// enter the measurement equally warm.
	for i := 0; i < warmup; i++ {
		for _, j := range order(i) {
			if _, err := publishOnce(ctx, writers[j], Modes[j], p, key); err != nil {
				t.Fatalf("warmup publish %s/%s: %v", fix.Name, Modes[j], err)
			}
		}
	}

	latencies := make([][]time.Duration, len(Modes))
	for j := range latencies {
		latencies[j] = make([]time.Duration, 0, n)
	}
	for i := 0; i < n; i++ {
		for _, j := range order(i) {
			d, err := publishOnce(ctx, writers[j], Modes[j], p, key)
			if err != nil {
				t.Fatalf("measured publish %s/%s op %d: %v", fix.Name, Modes[j], i, err)
			}
			latencies[j] = append(latencies[j], d)
		}
	}

	pts := make([]LatencyPoint, 0, len(Modes))
	for j, mode := range Modes {
		pts = append(pts, summarizeLatency(fix, mode, latencies[j]))
	}
	return pts
}

// summarizeLatency computes mean + nearest-rank p50/p95/p99 of the recorded
// latencies. Mirrors evaluation/writepath/stats.go's nearest-rank method so
// the percentile definitions are consistent across the evaluation.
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
		for _, pt := range measurePublishLatencyPair(ctx, t, env.brokers, fix, warmup, ops) {
			t.Logf("%s/%s: n=%d p50=%.0fµs p95=%.0fµs p99=%.0fµs mean=%.0fµs",
				pt.Fixture, pt.Mode, pt.N, pt.P50Us, pt.P95Us, pt.P99Us, pt.MeanUs)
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
				topic := fmt.Sprintf("bench-%s", topicSafe(b.Name()))
				createTopic(ctx, b, env.brokers, topic)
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

// topicSafe maps a name to the character set Kafka accepts in a topic
// ([a-zA-Z0-9._-]). Two sources of illegal characters reach topic names here:
// the '/' separators of a sub-benchmark path, and the '+' in the mode label
// "json+blob" — the latter makes the broker reject the write outright, so a
// mode name has to pass through this before it becomes part of a topic.
func topicSafe(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		case r == '.', r == '_', r == '-':
			return r
		default:
			return '-'
		}
	}, name)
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
