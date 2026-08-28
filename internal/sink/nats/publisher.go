// Package nats implements mirror.Publisher for a NATS JetStream broker.
//
// Each observed change is mapped to the IDTA wire-format payload
// (event.ToIDTAPayload), encoded (JSON or json+blob), and published to a
// configured subject. The stream is provisioned at startup via EnsureStream,
// which creates or updates the JetStream stream so that it persists messages on
// the configured subject.
//
// Subject = SINK_TOPIC config value (e.g. "aas-events"). Entity-type separation
// is achieved by running one adapter instance per entity type, each with its own
// SINK_TOPIC. Change type and entity ID live in the payload (sourceSemanticId,
// observableReference). This mirrors the Kafka design: one subject, ordering
// guaranteed by the sequential change stream and JetStream sequence numbers.
package nats

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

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

// jsPublisher is the subset of jetstream.JetStream the publisher needs for
// publishing, extracted so the publish path can be unit-tested without a real
// broker.
type jsPublisher interface {
	Publish(ctx context.Context, subj string, data []byte,
		opts ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

// encoder serialises an IDTA payload to the message value bytes.
type encoder func(event.IDTAEventPayload) ([]byte, error)

// Config configures the NATS JetStream publisher.
type Config struct {
	// URL is the NATS server URL (e.g. "nats://localhost:4222"). Required.
	URL string
	// Subject is the JetStream subject events are published to. Required.
	Subject string
	// Stream is the JetStream stream name. Defaults to defaultStream(Subject).
	Stream string
	// Encoding selects the payload wire encoding. Defaults to EncodingJSON.
	Encoding Encoding
	// Semantics supplies the change-type IRIs. When zero, the values are
	// loaded from the environment via event.LoadChangeTypeSemantics.
	Semantics event.ChangeTypeSemantics
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Publisher implements mirror.Publisher for a NATS JetStream subject.
// Use New to construct one; Close drains and disconnects the underlying
// connection.
type Publisher struct {
	nc      *nats.Conn
	pub     jsPublisher
	js      jetstream.JetStream
	subject string
	stream  string
	enc     encoder
	sem     event.ChangeTypeSemantics
	log     *slog.Logger
}

// New validates cfg, connects to the NATS server, and returns a Publisher.
// The connection is established eagerly so misconfigured URLs surface at
// startup rather than on the first Publish.
func New(cfg Config) (*Publisher, error) {
	if cfg.URL == "" {
		return nil, errors.New("nats: Config.URL is required")
	}
	if cfg.Subject == "" {
		return nil, errors.New("nats: Config.Subject is required")
	}
	enc, err := encoderFor(cfg.Encoding)
	if err != nil {
		return nil, err
	}

	stream := cfg.Stream
	if stream == "" {
		stream = defaultStream(cfg.Subject)
	}
	sem := cfg.Semantics
	if sem == (event.ChangeTypeSemantics{}) {
		sem = event.LoadChangeTypeSemantics()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	nc, err := nats.Connect(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("nats: connect to %q: %w", cfg.URL, err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("nats: create jetstream context: %w", err)
	}

	return &Publisher{
		nc:      nc,
		pub:     js,
		js:      js,
		subject: cfg.Subject,
		stream:  stream,
		enc:     enc,
		sem:     sem,
		log:     logger,
	}, nil
}

// Name implements mirror.Publisher.
func (p *Publisher) Name() string { return "nats:" + p.subject }

// Publish maps ev to the IDTA wire payload, encodes it, and publishes it to
// the configured subject. It returns only after the JetStream server has
// acknowledged; a non-nil error means the event was not durably accepted and
// the caller must not advance the checkpoint.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, commitID string) error {
	return p.publish(ctx, p.subject, ev, commitID)
}

// PublishTo implements mirror.TopicPublisher: like Publish, but to subject
// instead of the configured default subject. The stream provisioned by
// EnsureStream only covers the default subject; a routed subject must be
// matched by an existing stream for the publish to be acknowledged.
func (p *Publisher) PublishTo(ctx context.Context, subject string, ev event.Event, commitID string) error {
	return p.publish(ctx, subject, ev, commitID)
}

// publish is the shared encode-and-publish path of Publish and PublishTo.
func (p *Publisher) publish(ctx context.Context, subject string, ev event.Event, commitID string) error {
	payload, err := event.ToIDTAPayload(ev, p.sem)
	if err != nil {
		return fmt.Errorf("nats: map event: %w", err)
	}
	payload.CommitID = commitID
	data, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("nats: encode payload: %w", err)
	}
	if _, err := p.pub.Publish(ctx, subject, data); err != nil {
		return fmt.Errorf("nats: publish to subject %q: %w", subject, err)
	}
	return nil
}

// EnsureStream creates or updates the JetStream stream so that it persists
// messages on the configured subject. Call it once at startup before the first
// Publish. It is idempotent: running it against an existing stream with the
// same configuration is safe.
func (p *Publisher) EnsureStream(ctx context.Context) error {
	_, err := p.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     p.stream,
		Subjects: []string{p.subject},
	})
	if err != nil {
		return fmt.Errorf("nats: ensure stream %q on subject %q: %w", p.stream, p.subject, err)
	}
	return nil
}

// EnsureSubjectStream creates or updates a JetStream stream covering subject —
// the routed-destination counterpart of EnsureStream. The bridge calls it
// before the first PublishTo on a routed subject (BasicEventElement
// messageTopic), since JetStream only acknowledges publishes on subjects an
// existing stream matches. Idempotent per subject.
func (p *Publisher) EnsureSubjectStream(ctx context.Context, subject string) error {
	_, err := p.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     routedStreamName(subject),
		Subjects: []string{subject},
	})
	if err != nil {
		return fmt.Errorf("nats: ensure stream for routed subject %q: %w", subject, err)
	}
	return nil
}

// Close drains the NATS connection (flushes pending messages before
// disconnecting) and releases all resources.
func (p *Publisher) Close() error {
	return p.nc.Drain()
}

// defaultStream derives the JetStream stream name from a subject by
// upper-casing it and replacing "." with "-" so the name is a valid JetStream
// stream identifier (no dots allowed in stream names).
func defaultStream(subject string) string {
	return strings.ToUpper(strings.NewReplacer(".", "-").Replace(subject))
}

// routedStreamName derives a valid, collision-free JetStream stream name for a
// routed subject. Routed subjects come from model data (BasicEventElement
// messageTopic), not configuration, so they may carry characters JetStream
// forbids in stream names (e.g. "/" in MQTT-style topics) — those are replaced
// — and two distinct subjects must never map to the same stream name (a shared
// name would make CreateOrUpdateStream re-point the stream and break acks for
// the earlier subject), so an FNV hash of the original subject is appended.
func routedStreamName(subject string) string {
	h := fnv.New32a()
	h.Write([]byte(subject))

	var b strings.Builder
	for _, r := range strings.ToUpper(subject) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return fmt.Sprintf("ROUTED-%s-%08X", b.String(), h.Sum32())
}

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
		return nil, fmt.Errorf("nats: unknown encoding %q", enc)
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

// Compile-time assertion.
var _ mirror.TopicPublisher = (*Publisher)(nil)
