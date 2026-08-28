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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// SinkName is the prefix returned by Publisher.Name() (for logging/metrics).
const SinkName = "kafka"

// defaultMaxAttempts is kafka-go's own default; restated so an unset
// Config.MaxAttempts still retries transient failures.
const defaultMaxAttempts = 10

// Encoding selects the wire encoding of the published IDTA payload.
type Encoding string

const (
	// EncodingJSON serialises the IDTA payload as JSON. Default.
	// The Payload field is embedded as a native JSON object.
	EncodingJSON Encoding = "json"
	// EncodingJSONString serialises the Payload field as a JSON-escaped
	// string holding the marshalled JSON text (double-encoded, no base64).
	// Satisfies Part 1's OpenAPI-declared `payload: type: string`, but not
	// the metamodel-level BlobType primitive, which specifically mandates
	// base64.
	EncodingJSONString Encoding = "json+string"
	// EncodingJSONBase64 serialises the Payload field as a bare base64
	// string of the marshalled JSON bytes, with no object wrapper — the
	// literal wire form Part 1's metamodel specifies for EventPayload.payload
	// (typed BlobType, always base64 in JSON).
	EncodingJSONBase64 Encoding = "json+base64"
	// EncodingJSONBlob serialises the outer envelope as JSON but wraps the
	// Payload field as a Blob object (contentType=application/json,
	// base64-encoded JSON bytes as value), following the IDTA Discussion
	// Paper (05/2025) Blob mapping rule. Note this models the `Blob`
	// SubmodelElement *class* shape, which is not what EventPayload.payload
	// is actually typed as (BlobType, the primitive) — kept as the reading
	// an implementer following the Discussion Paper's prose is likely to
	// reach.
	EncodingJSONBlob Encoding = "json+blob"
)

// messageWriter is the subset of *kafkago.Writer the publisher needs, extracted
// so the publish path can be unit-tested without a real broker.
type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

// encoder serialises an IDTA payload to the message value bytes.
type encoder func(event.IDTAEventPayload) ([]byte, error)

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

// encoderFor selects the payload encoder for enc.
func encoderFor(enc Encoding) (encoder, error) {
	switch enc {
	case EncodingJSON, "":
		return jsonEncoder, nil
	case EncodingJSONString:
		return jsonStringEncoder, nil
	case EncodingJSONBase64:
		return jsonBase64Encoder, nil
	case EncodingJSONBlob:
		return jsonBlobEncoder, nil
	default:
		return nil, fmt.Errorf("kafka: unknown encoding %q", enc)
	}
}

// jsonEncoder serialises the IDTA payload as JSON with the Payload field
// embedded as a native JSON object.
func jsonEncoder(p event.IDTAEventPayload) ([]byte, error) {
	return json.Marshal(p)
}

// stringEnvelope is the json+string and json+base64 wire format: identical to
// IDTAEventPayload but with the Payload field replaced by a plain string
// (JSON text for jsonStringEncoder, base64 for jsonBase64Encoder). Kept local
// so IDTAEventPayload stays transport-neutral.
type stringEnvelope struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     string         `json:"sourceSemanticId,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID string         `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            string         `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	Payload              *string        `json:"payload,omitempty"`
}

func stringEnvelopeFrom(p event.IDTAEventPayload) stringEnvelope {
	return stringEnvelope{
		Source:               p.Source,
		SourceSemanticID:     p.SourceSemanticID,
		ObservableReference:  p.ObservableReference,
		ObservableSemanticID: p.ObservableSemanticID,
		Topic:                p.Topic,
		SubjectID:            p.SubjectID,
		CommitID:             p.CommitID,
		Timestamp:            p.Timestamp,
	}
}

// jsonStringEncoder serialises the outer envelope as JSON but wraps the
// Payload field as a JSON-escaped string (double-encoded JSON text, no
// base64). Satisfies EventPayload.payload's OpenAPI `type: string`, but not
// Part 1's BlobType primitive.
func jsonStringEncoder(p event.IDTAEventPayload) ([]byte, error) {
	env := stringEnvelopeFrom(p)
	if p.Payload != nil {
		inner, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for json+string: %w", err)
		}
		s := string(inner)
		env.Payload = &s
	}
	return json.Marshal(env)
}

// jsonBase64Encoder serialises the outer envelope as JSON but wraps the
// Payload field as a bare base64 string of the marshalled JSON bytes, with no
// object wrapper — the literal wire form Part 1's metamodel specifies for
// EventPayload.payload (BlobType).
func jsonBase64Encoder(p event.IDTAEventPayload) ([]byte, error) {
	env := stringEnvelopeFrom(p)
	if p.Payload != nil {
		inner, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for json+base64: %w", err)
		}
		s := base64.StdEncoding.EncodeToString(inner)
		env.Payload = &s
	}
	return json.Marshal(env)
}

// blobEnvelope is the json+blob wire format: identical to IDTAEventPayload but
// with the Payload field replaced by a Blob (contentType + base64 value).
// Kept local to the encoder so IDTAEventPayload stays transport-neutral.
type blobEnvelope struct {
	Source               map[string]any `json:"source,omitempty"`
	SourceSemanticID     string         `json:"sourceSemanticId,omitempty"`
	ObservableReference  map[string]any `json:"observableReference"`
	ObservableSemanticID string         `json:"observableSemanticId,omitempty"`
	Topic                string         `json:"topic,omitempty"`
	SubjectID            string         `json:"subjectId,omitempty"`
	CommitID             string         `json:"commitId,omitempty"`
	Timestamp            time.Time      `json:"timestamp"`
	Payload              *blobField     `json:"payload,omitempty"`
}

type blobField struct {
	ContentType string `json:"contentType"`
	Value       string `json:"value"`
}

// jsonBlobEncoder serialises the outer envelope as JSON but wraps the Payload
// field as a Blob: contentType=application/json, value=base64(JSON(payload)).
func jsonBlobEncoder(p event.IDTAEventPayload) ([]byte, error) {
	env := blobEnvelope{
		Source:               p.Source,
		SourceSemanticID:     p.SourceSemanticID,
		ObservableReference:  p.ObservableReference,
		ObservableSemanticID: p.ObservableSemanticID,
		Topic:                p.Topic,
		SubjectID:            p.SubjectID,
		CommitID:             p.CommitID,
		Timestamp:            p.Timestamp,
	}
	if p.Payload != nil {
		payloadBytes, err := json.Marshal(p.Payload)
		if err != nil {
			return nil, fmt.Errorf("marshal payload for blob: %w", err)
		}
		env.Payload = &blobField{
			ContentType: "application/json",
			Value:       base64.StdEncoding.EncodeToString(payloadBytes),
		}
	}
	return json.Marshal(env)
}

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
