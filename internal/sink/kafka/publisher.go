// Package kafka implements mirror.Publisher for an Apache Kafka broker using
// the pure-Go github.com/segmentio/kafka-go client (no CGo / librdkafka).
//
// Each observed change is mapped to the IDTA wire-format payload
// (event.ToIDTAPayload), encoded (JSON), and written to a configured topic. The
// changed entity's id is used as the Kafka message key so all changes to one
// entity hash to the same partition and therefore stay ordered, even across a
// multi-partition topic.
//
// Durability and retries are delegated to the kafka-go Writer: RequiredAcks
// controls how many in-sync replicas must acknowledge before Publish returns,
// and MaxAttempts bounds the automatic retry of transient write failures.
// Publish only returns nil once the broker has acknowledged, which is what the
// mirror pipeline relies on before advancing the checkpoint.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/wire"
)

// SinkName is the prefix returned by Publisher.Name() (for logging/metrics).
const SinkName = "kafka"

// defaultMaxAttempts is kafka-go's own default; restated so an unset
// Config.MaxAttempts still retries transient failures.
const defaultMaxAttempts = 10

// Encoding selects the wire encoding of the published IDTA payload. See
// package wire for the encoders themselves, shared across every sink.
type Encoding = wire.Encoding

const (
	EncodingJSON       = wire.EncodingJSON
	EncodingJSONString = wire.EncodingJSONString
	EncodingJSONBase64 = wire.EncodingJSONBase64
	EncodingJSONBlob   = wire.EncodingJSONBlob
)

// messageWriter is the subset of *kafkago.Writer the publisher needs, extracted
// so the publish path can be unit-tested without a real broker.
type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

// encoder serialises an IDTA payload to the message value bytes.
type encoder = wire.Encoder

// Config configures the Kafka publisher.
type Config struct {
	// URL is a comma-separated list of broker addresses (host:port). Required.
	URL string
	// Topic is the Kafka topic events are published to. Required.
	Topic string
	// Acks selects the acknowledgment level: "none", "one" or "all".
	// Defaults to "all" (wait for all in-sync replicas) for durability.
	Acks string
	// MaxAttempts bounds automatic retries of a failed write. Defaults to
	// defaultMaxAttempts when <= 0.
	MaxAttempts int
	// Encoding selects the payload wire encoding. Defaults to EncodingJSON.
	Encoding Encoding
	// Semantics supplies the change-type IRIs. When zero, the values are
	// loaded from the environment via event.LoadChangeTypeSemantics.
	Semantics event.ChangeTypeSemantics
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Publisher implements mirror.Publisher for a Kafka topic. Use New to construct
// one; Close releases the underlying writer.
type Publisher struct {
	w     messageWriter
	url   string
	topic string
	enc   encoder
	sem   event.ChangeTypeSemantics
	log   *slog.Logger
}

// New validates cfg and returns a Publisher backed by a kafka-go Writer.
//
// kafka-go connects lazily, so New performs no network I/O; a broker outage
// only surfaces on the first Publish.
func New(cfg Config) (*Publisher, error) {
	if cfg.URL == "" {
		return nil, errors.New("kafka: Config.URL is required")
	}
	if cfg.Topic == "" {
		return nil, errors.New("kafka: Config.Topic is required")
	}
	enc, err := encoderFor(cfg.Encoding)
	if err != nil {
		return nil, err
	}
	acks, err := requiredAcks(cfg.Acks)
	if err != nil {
		return nil, err
	}

	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	sem := cfg.Semantics
	if sem == (event.ChangeTypeSemantics{}) {
		sem = event.LoadChangeTypeSemantics()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	w := &kafkago.Writer{
		Addr: kafkago.TCP(splitBrokers(cfg.URL)...),
		// Writer.Topic stays unset: kafka-go only allows a per-message topic
		// when the writer has none, and PublishTo needs per-message topics.
		// Publish sets the configured default topic on each message instead.
		// Hash balancer partitions by message key → per-entity ordering.
		Balancer:     &kafkago.Hash{},
		RequiredAcks: acks,
		MaxAttempts:  maxAttempts,
		// The pipeline publishes synchronously, one event per WriteMessages,
		// and must not advance the checkpoint before the broker has
		// acknowledged — batching can never accumulate more than one message
		// here. With the kafka-go defaults (BatchSize=100, BatchTimeout=1s)
		// every single message would wait out the full batch timeout, costing
		// ~1s of latency per event. BatchSize=1 sends immediately.
		BatchSize: 1,
		// kafka-go defaults this to false, which leaves the event topic
		// permanently unwritable if it wasn't pre-created (the checkpoint
		// topic, by contrast, is created explicitly via CreateTopics).
		// Convenient for dev/CI; a production deployment should provision
		// topics explicitly (partition/replication sizing) rather than rely
		// on broker auto-create defaults — revisit before a production
		// rollout of this sink.
		AllowAutoTopicCreation: true,
	}

	return &Publisher{
		w:     w,
		url:   cfg.URL,
		topic: cfg.Topic,
		enc:   enc,
		sem:   sem,
		log:   logger,
	}, nil
}

// Name implements mirror.Publisher.
func (p *Publisher) Name() string { return SinkName + ":" + p.topic }

// Publish maps ev to the IDTA wire payload, encodes it, and writes it to the
// topic keyed by the changed entity's id. It returns only after the broker has
// acknowledged (per RequiredAcks); a non-nil error means the event was not
// durably accepted and the caller must not advance the checkpoint.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, commitID string) error {
	return p.publish(ctx, p.topic, ev, commitID)
}

// PublishTo implements mirror.TopicPublisher: like Publish, but to topic
// instead of the configured default topic. Only the default topic is
// provisioned via EnsureTopic; routed topics rely on the writer's
// AllowAutoTopicCreation (broker-side auto-create on first write).
func (p *Publisher) PublishTo(ctx context.Context, topic string, ev event.Event, commitID string) error {
	return p.publish(ctx, topic, ev, commitID)
}

// publish is the shared map-encode-write path of Publish and PublishTo.
func (p *Publisher) publish(ctx context.Context, topic string, ev event.Event, commitID string) error {
	payload, err := event.ToIDTAPayload(ev, p.sem)
	if err != nil {
		return fmt.Errorf("kafka: map event: %w", err)
	}
	payload.CommitID = commitID
	value, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("kafka: encode payload: %w", err)
	}

	msg := kafkago.Message{
		Topic: topic,
		Key:   []byte(event.ObservableReferenceID(payload.ObservableReference)),
		Value: value,
	}
	if err := p.w.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka: publish to topic %q: %w", topic, err)
	}
	return nil
}

// EnsureTopic provisions the event topic with a single partition and default
// cleanup policy if it does not already exist. Call it once at startup before
// the first Publish to avoid the timing race where AllowAutoTopicCreation
// triggers broker-side creation but the first produce arrives before the
// partition leader is elected.
func (p *Publisher) EnsureTopic(ctx context.Context) error {
	brokers := splitBrokers(p.url)
	conn, err := dialAny(brokers, func(addr string) (*kafkago.Conn, error) {
		return kafkago.DialContext(ctx, "tcp", addr)
	})
	if err != nil {
		return fmt.Errorf("kafka: dial broker: %w", err)
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("kafka: find controller: %w", err)
	}
	cc, err := kafkago.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("kafka: dial controller: %w", err)
	}
	defer cc.Close()

	err = cc.CreateTopics(kafkago.TopicConfig{
		Topic:             p.topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	})
	if err != nil {
		return fmt.Errorf("kafka: create event topic %q: %w", p.topic, err)
	}
	return nil
}

// Close releases the underlying writer.
func (p *Publisher) Close() error { return p.w.Close() }

// encoderFor selects the payload encoder for enc. See package wire for the
// encoders themselves, shared across every sink.
func encoderFor(enc Encoding) (encoder, error) { return wire.EncoderFor(enc) }

// jsonEncoder and its siblings alias the shared implementations in package
// wire; kept as package-level vars so existing call sites and tests in this
// package are unaffected by the dedup.
var (
	jsonEncoder       = wire.JSONEncoder
	jsonStringEncoder = wire.JSONStringEncoder
	jsonBase64Encoder = wire.JSONBase64Encoder
	jsonBlobEncoder   = wire.JSONBlobEncoder
)

// requiredAcks maps the textual acks level to a kafka-go RequiredAcks.
func requiredAcks(s string) (kafkago.RequiredAcks, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "none":
		return kafkago.RequireNone, nil
	case "one":
		return kafkago.RequireOne, nil
	case "all", "":
		return kafkago.RequireAll, nil
	default:
		return 0, fmt.Errorf("kafka: invalid acks %q (want none, one or all)", s)
	}
}

// splitBrokers parses a comma-separated broker list into trimmed, non-empty
// addresses.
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

// Compile-time assertions.
var (
	_ mirror.TopicPublisher = (*Publisher)(nil)
	_ messageWriter         = (*kafkago.Writer)(nil)
)
