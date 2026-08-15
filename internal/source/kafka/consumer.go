// Package kafka implements mirror.SourceAdapter for consuming
// IDTAEventPayload messages from a Kafka topic — the IN-mirror counterpart
// of the OUT publisher in internal/sink/kafka.
//
// The consumer reads JSON-encoded IDTAEventPayload messages from a
// single-partition topic and emits them as IngestedEvent on the mirror
// pipeline. The Kafka offset is carried as StreamItem.Checkpoint (big-endian
// uint64), so the caller can persist it via mirror.CheckpointStore for
// at-least-once resume.
//
// Only partition 0 is consumed; the OUT publisher uses a
// single-partition topic (see internal/sink/kafka/publisher.go EnsureTopic),
// so all events land on partition 0. If the topic has more than one partition
// the consumer still reads only partition 0 and silently ignores the rest.
package kafka

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Config configures the Kafka IN consumer.
type Config struct {
	// URL is a comma-separated list of broker addresses (host:port). Required.
	URL string
	// Topic is the Kafka topic to consume events from. Required.
	Topic string
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Consumer implements mirror.SourceAdapter by reading IDTAEventPayload
// messages from a Kafka topic and emitting them as IngestedEvent.
type Consumer struct {
	cfg Config
	log *slog.Logger
}

// Compile-time assertion.
var _ mirror.SourceAdapter = (*Consumer)(nil)

// New validates cfg and returns a Consumer. The actual Kafka connection is
// established lazily in Start, so configuration errors surface immediately
// but broker outages only appear on the first read.
func New(cfg Config) (*Consumer, error) {
	if cfg.URL == "" {
		return nil, errors.New("kafka consumer: Config.URL is required")
	}
	if cfg.Topic == "" {
		return nil, errors.New("kafka consumer: Config.Topic is required")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Consumer{cfg: cfg, log: logger}, nil
}

// Name implements mirror.SourceAdapter.
func (c *Consumer) Name() string { return "kafka-in:" + c.cfg.Topic }

// Start implements mirror.SourceAdapter.
//
// It creates a kafka-go reader on partition 0 and seeks to the given
// checkpoint (a big-endian int64 offset). When from is nil the reader
// starts at the latest offset (live tail; no replay of pre-existing
// messages). The returned channel emits one StreamItem per consumed
// message with the offset+1 as Checkpoint. The channel is closed when
// ctx is cancelled or the reader encounters an unrecoverable error.
func (c *Consumer) Start(ctx context.Context, from mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	brokers := splitBrokers(c.cfg.URL)

	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:   brokers,
		Topic:     c.cfg.Topic,
		Partition: 0,
		// kafka-go defaults to MinBytes=1 (return data as soon as any is
		// available) which keeps latency low for our low-throughput use case.
		MinBytes: 1,
		MaxBytes: 10e6, // 10 MB max batch
		MaxWait:  5 * time.Second,
	})

	if len(from) > 0 {
		offset := int64(binary.BigEndian.Uint64(from))
		if err := r.SetOffset(offset); err != nil {
			_ = r.Close()
			return nil, fmt.Errorf("kafka consumer: set offset %d on topic %q: %w", offset, c.cfg.Topic, err)
		}
	} else {
		// First start → live tail. kafka-go's default for a non-group reader
		// is the first offset, so we must explicitly seek to the latest.
		if err := r.SetOffset(kafkago.LastOffset); err != nil {
			_ = r.Close()
			return nil, fmt.Errorf("kafka consumer: seek to latest on topic %q: %w", c.cfg.Topic, err)
		}
	}

	ch := make(chan mirror.StreamItem)
	go c.pump(ctx, r, ch)
	return ch, nil
}

// Close is a no-op: the reader created in Start is closed by pump when the
// goroutine exits. Resources are released when the channel closes.
func (c *Consumer) Close() error { return nil }

// pump reads messages from r, decodes them from JSON to IDTAEventPayload,
// wraps them as IngestedEvent, and emits StreamItems on ch.
func (c *Consumer) pump(ctx context.Context, r *kafkago.Reader, ch chan<- mirror.StreamItem) {
	defer close(ch)
	defer func() {
		if err := r.Close(); err != nil {
			c.log.Error("kafka consumer: close reader", "error", err)
		}
	}()

	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return
			}
			c.log.Error("kafka consumer: read error, terminating", "error", err)
			return
		}

		payload, err := decodeIDTAPayload(msg.Value)
		if err != nil {
			c.log.Error("kafka consumer: decode payload, dropping message",
				"error", err, "offset", msg.Offset, "partition", msg.Partition)
			continue
		}

		// Checkpoint is the offset AFTER this message. Storing this ensures
		// that on restart we resume at the next unseen message.
		cp := make(mirror.Checkpoint, 8)
		binary.BigEndian.PutUint64(cp, uint64(msg.Offset+1))

		item := mirror.StreamItem{
			Event:      &event.IngestedEvent{Payload: payload},
			Checkpoint: cp,
			// No CommitID: this is the inbound path, whose only consumer is the
			// REST Applier and which has no database commit behind the change.
		}

		select {
		case ch <- item:
		case <-ctx.Done():
			return
		}
	}
}

// decodeIDTAPayload unmarshals JSON-encoded IDTAEventPayload bytes. It
// handles the json encoding mode (Payload embedded as a native JSON object);
// the json+blob mode is not yet supported and will return the raw idta
// payload with Payload=nil (the blob field is unmapped).
func decodeIDTAPayload(data []byte) (event.IDTAEventPayload, error) {
	var payload event.IDTAEventPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return payload, fmt.Errorf("decode idta payload: %w", err)
	}
	return payload, nil
}

// splitBrokers parses a comma-separated broker list into trimmed, non-empty
// addresses. Duplicated from internal/sink/kafka to avoid a circular import
// (the source package must not depend on the sink package).
func splitBrokers(url string) []string {
	parts := strings.Split(url, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		if b := strings.TrimSpace(p); b != "" {
			brokers = append(brokers, b)
		}
	}
	return brokers
}
