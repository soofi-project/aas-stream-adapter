// Package kafka implements mirror.Publisher for an Apache Kafka broker using
// the pure-Go github.com/segmentio/kafka-go client (no CGo / librdkafka).
//
// Each observed change is mapped to the IDTA wire-format payload
// (event.ToIDTAPayload), encoded in one of the wire encodings (package wire),
// and written to a configured topic. The key values of the payload's
// observableReference, joined by "/", are the Kafka message key, so all
// changes to one observable hash to the same partition and stay ordered, even
// across a multi-partition topic. Events of different observables are ordered
// only on a single-partition topic.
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
	"os"
	"strconv"
	"strings"
	"time"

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

// DefaultMaxMessageBytes is the producer-side message size limit applied when
// SINK_KAFKA_MAX_MESSAGE_BYTES is unset: 10 MiB, matching the example broker's
// message.max.bytes. kafka-go's own default is 1 MiB, which would reject a
// larger event client-side although the broker accepts it.
const DefaultMaxMessageBytes int64 = 10 << 20

// maxMessageBytesEnv names the setting that raises the producer-side limit.
const maxMessageBytesEnv = "SINK_KAFKA_MAX_MESSAGE_BYTES"

// LoadMaxMessageBytes reads SINK_KAFKA_MAX_MESSAGE_BYTES (a positive integer
// number of bytes) and returns the producer-side message size limit, or
// DefaultMaxMessageBytes when unset. The broker's message.max.bytes (and the
// topic's max.message.bytes) must be at least as large.
func LoadMaxMessageBytes() (int64, error) {
	s := strings.TrimSpace(os.Getenv(maxMessageBytesEnv))
	if s == "" {
		return DefaultMaxMessageBytes, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("kafka: invalid %s %q (want a positive number of bytes)", maxMessageBytesEnv, s)
	}
	return n, nil
}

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
	// MaxMessageBytes is the largest message the producer sends (kafka-go
	// BatchBytes). Defaults to DefaultMaxMessageBytes when <= 0.
	MaxMessageBytes int64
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
	// maxBytes is the producer-side limit, kept for error reporting.
	maxBytes int64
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
	maxBytes := cfg.MaxMessageBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxMessageBytes
	}
	// Visible before the first oversize event: compare with the broker's
	// message.max.bytes.
	logger.Info("kafka: producer message size limit", "maxMessageBytes", maxBytes, "setting", maxMessageBytesEnv)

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
		// kafka-go rejects a single message above BatchBytes (default 1 MiB)
		// client-side, whatever the broker would accept.
		BatchBytes: maxBytes,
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

		maxBytes: maxBytes,
	}, nil
}

// Name implements mirror.Publisher.
func (p *Publisher) Name() string { return SinkName + ":" + p.topic }

// Publish maps ev to the IDTA wire payload, encodes it, and writes it to the
// topic keyed by the changed entity's id. It returns only after the broker has
// acknowledged (per RequiredAcks); a non-nil error means the event was not
// durably accepted and the caller must not advance the checkpoint.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	return p.publish(ctx, p.topic, ev, env)
}

// PublishTo implements mirror.TopicPublisher: like Publish, but to topic
// instead of the configured default topic. It does not create topic itself:
// the bridge calls EnsureRoutedTopic once per routed topic before the first
// PublishTo. The writer's AllowAutoTopicCreation is the fallback when that
// fails, and it is needed either way: only with it does the writer ask the
// broker about a topic missing from its cached metadata instead of failing
// until the next metadata refresh.
func (p *Publisher) PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	return p.publish(ctx, topic, ev, env)
}

// publish is the shared map-encode-write path of Publish and PublishTo.
func (p *Publisher) publish(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	payload, err := event.ToIDTAPayload(ev, env, p.sem)
	if err != nil {
		return fmt.Errorf("kafka: map event: %w", err)
	}
	// topic is where this event goes: the routed messageTopic, else the
	// configured default (Part 1 EventPayload.topic).
	payload.Topic = topic
	value, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("kafka: encode payload: %w", err)
	}

	msg := kafkago.Message{
		Topic: topic,
		Key:   []byte(event.ObservableReferenceID(payload.ObservableReference)),
		Value: value,
	}
	if err := writeMessages(ctx, p.w, msg); err != nil {
		if tooLarge(err) {
			tl := &mirror.EventTooLargeError{
				Sink: SinkName,
				Size: len(msg.Key) + len(msg.Value),
				Hint: maxMessageBytesEnv + " on the adapter and message.max.bytes on the broker " +
					"(and max.message.bytes on the topic)",
			}
			// Only the client-side check knows the limit it applied; a broker
			// rejection reports none, and the producer limit would mislead.
			var clientSide kafkago.MessageTooLargeError
			if errors.As(err, &clientSide) {
				tl.Limit = int(p.maxBytes)
			}
			err = tl
		}
		return fmt.Errorf("kafka: publish to topic %q: %w", topic, err)
	}
	return nil
}

// tooLarge reports whether err is the client-side MessageTooLargeError or the
// broker's MESSAGE_TOO_LARGE, also inside the WriteErrors a failed batch yields.
func tooLarge(err error) bool {
	if errors.Is(err, kafkago.MessageSizeTooLarge) {
		return true
	}
	var we kafkago.WriteErrors
	if errors.As(err, &we) {
		for _, e := range we {
			if e != nil && errors.Is(e, kafkago.MessageSizeTooLarge) {
				return true
			}
		}
	}
	return false
}

// unknownTopicTimeout bounds how long writeMessages retries a write the
// broker answers with "Unknown Topic Or Partition".
const unknownTopicTimeout = 15 * time.Second

// writeMessages writes msgs and retries, with backoff up to one second and for
// at most unknownTopicTimeout, while the write fails with "Unknown Topic Or
// Partition".
//
// A topic created a moment earlier is not yet known to every broker: until a
// broker's metadata has caught up with the controller, it answers that error.
// kafka-go's Writer asks for the partition count before its own retry loop and
// returns the error at once (writer.go, partitions), so MaxAttempts does not
// cover it. Waiting for the leader after a create narrows that window but does
// not close it, as another broker may answer the Writer's metadata request. In
// the pipeline a failed write ends the run; for a first checkpoint, the
// restart then finds none and starts live. With AllowAutoTopicCreation set,
// the Writer sends a fresh metadata request on each attempt for a topic its
// cache does not know, so a retry sees the broker's current state.
func writeMessages(ctx context.Context, w messageWriter, msgs ...kafkago.Message) error {
	deadline := time.Now().Add(unknownTopicTimeout)
	backoff := 50 * time.Millisecond
	for {
		err := w.WriteMessages(ctx, msgs...)
		if err == nil || !errors.Is(err, kafkago.UnknownTopicOrPartition) || time.Now().Add(backoff).After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > time.Second {
			backoff = time.Second
		}
	}
}

// EnsureTopic provisions the event topic with a single partition, the broker's
// default replication factor and default cleanup policy if it does not already
// exist, and warns if an existing topic has more than one partition. Call it
// once at startup before the first Publish to avoid the timing race where
// AllowAutoTopicCreation triggers broker-side creation but the first produce
// arrives before the partition leader is elected.
func (p *Publisher) EnsureTopic(ctx context.Context) error {
	brokers := splitBrokers(p.url)
	err := createTopic(ctx, brokers, kafkago.TopicConfig{
		Topic:             p.topic,
		NumPartitions:     1,
		ReplicationFactor: -1,
	})
	if err != nil {
		return fmt.Errorf("kafka: create event topic %q: %w", p.topic, err)
	}
	p.warnIfPartitioned(ctx, brokers)
	return nil
}

// warnIfPartitioned warns when the event topic has more than one partition, as
// a topic created before the adapter may. Events are keyed by
// observableReference, so order holds per observable on any topic, but order
// across observables (a container before its child, a submodel's element
// events before its deletion) only on a single partition.
func (p *Publisher) warnIfPartitioned(ctx context.Context, brokers []string) {
	client := &kafkago.Client{Addr: kafkago.TCP(brokers...)}
	res, err := client.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{p.topic}})
	if err != nil {
		p.log.Debug("kafka: could not read event topic metadata", "topic", p.topic, "error", err)
		return
	}
	for _, t := range res.Topics {
		if t.Name == p.topic && len(t.Partitions) > 1 {
			p.log.Warn("kafka: event topic has more than one partition; order holds per observableReference only, not across observables",
				"topic", p.topic, "partitions", len(t.Partitions))
		}
	}
}

// createTopic creates cfg through kafka-go's Client, which sends the request to
// the cluster controller and negotiates CreateTopics v4 or later, so -1 for
// partitions or replication factor selects the broker default
// (num.partitions, default.replication.factor; Kafka 2.4+). Conn.CreateTopics
// speaks only v0 to v2, where the broker rejects -1. A topic that already
// exists counts as success; its configuration is left as it is.
func createTopic(ctx context.Context, brokers []string, cfg kafkago.TopicConfig) error {
	client := &kafkago.Client{Addr: kafkago.TCP(brokers...)}
	res, err := client.CreateTopics(ctx, &kafkago.CreateTopicsRequest{Topics: []kafkago.TopicConfig{cfg}})
	if err != nil {
		return err
	}
	if err := res.Errors[cfg.Topic]; err != nil && !errors.Is(err, kafkago.TopicAlreadyExists) {
		return err
	}
	return nil
}

// routedTopicTimeout bounds EnsureRoutedTopic. PublishTo runs on the
// pipeline's long-lived context, so a leader that never answers must not
// stall the pipeline.
const routedTopicTimeout = 15 * time.Second

// EnsureRoutedTopic creates a routed topic (a BasicEventElement's
// messageTopic) with the broker's default partition count and replication
// factor, exactly what broker auto-create would apply, and then waits until
// its partition leader answers. Without it the first produce to a new topic
// fails with "Unknown Topic Or Partition", which kafka-go does not retry
// (#266). A topic
// that already exists counts as success and is waited on too, so a caller
// that lost a concurrent create does not publish before the leader is up.
// Any other create error (for example a missing CreateTopics permission)
// returns at once, leaving the writer's AllowAutoTopicCreation as fallback.
func (p *Publisher) EnsureRoutedTopic(ctx context.Context, topic string) error {
	ctx, cancel := context.WithTimeout(ctx, routedTopicTimeout)
	defer cancel()
	if err := p.createRoutedTopic(ctx, topic); err != nil && !errors.Is(err, kafkago.TopicAlreadyExists) {
		// ValidateTopic has passed the name, so an invalid topic here is one
		// the broker refuses for its own state: a name that collides with an
		// existing topic once '.' and '_' are equated.
		if errors.Is(err, kafkago.InvalidTopic) {
			return fmt.Errorf("kafka: create routed topic %q: %w: %w", topic, mirror.ErrTopicRejected, err)
		}
		return fmt.Errorf("kafka: create routed topic %q: %w", topic, err)
	}
	if err := p.awaitLeader(ctx, topic); err != nil {
		return fmt.Errorf("kafka: routed topic %q has no leader: %w", topic, err)
	}
	return nil
}

// createRoutedTopic creates topic through the cluster controller. -1 for
// partitions and replication factor selects the broker defaults
// (num.partitions, default.replication.factor; CreateTopics v4+, Kafka 2.4+).
func (p *Publisher) createRoutedTopic(ctx context.Context, topic string) error {
	return createTopic(ctx, splitBrokers(p.url), kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     -1,
		ReplicationFactor: -1,
	})
}

// awaitLeader polls until the leader of topic's partition 0 answers an
// offsets request, backing off up to one second, or until ctx ends.
func (p *Publisher) awaitLeader(ctx context.Context, topic string) error {
	brokers := splitBrokers(p.url)
	backoff := 50 * time.Millisecond
	for {
		conn, err := dialAny(brokers, func(addr string) (*kafkago.Conn, error) {
			return kafkago.DialLeader(ctx, "tcp", addr, topic, 0)
		})
		if err == nil {
			applyDeadline(ctx, conn)
			_, _, err = conn.ReadOffsets()
			conn.Close()
			if err == nil {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > time.Second {
			backoff = time.Second
		}
	}
}

// applyDeadline bounds every request on conn by ctx's deadline, if any.
func applyDeadline(ctx context.Context, conn *kafkago.Conn) {
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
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
