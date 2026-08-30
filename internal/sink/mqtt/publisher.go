// Package mqtt implements mirror.Publisher for an MQTT broker using the
// Eclipse Paho client (github.com/eclipse/paho.mqtt.golang).
//
// Each observed change is mapped to the IDTA wire-format payload
// (event.ToIDTAPayload), encoded (JSON or json+blob), and published to a
// configurable topic. Publish blocks until the broker has acknowledged at the
// configured QoS level (QoS 0 returns once the packet is handed to the
// broker); a non-nil error means the event was not accepted and the caller
// must not advance the checkpoint.
//
// Topic = SINK_TOPIC config value (e.g. "aas/events"). Entity-type separation
// is achieved by running one adapter instance per entity type, each with its
// own SINK_TOPIC — same single-topic-per-instance model as the Kafka and NATS
// sinks. MQTT topics are created implicitly on first publish, so the publisher
// implements no EnsureTopic/EnsureStream hook.
//
// AutoReconnect is enabled: Paho re-establishes the TCP session transparently
// on connection loss. The mirror pipeline's sequential, checkpointed delivery
// means a transient disconnect surfaces as a Publish error and the next
// pipeline tick retries the same event after the client has reconnected.
package mqtt

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// SinkName is the prefix returned by Publisher.Name() (for logging/metrics).
const SinkName = "mqtt"

// DefaultQoS is the quality-of-service level LoadQoS applies when
// SINK_MQTT_QOS is unset: at-least-once, so Publish blocks until the broker
// has accepted the message — matching the mirror pipeline's durability
// contract.
const DefaultQoS byte = 1

// LoadQoS reads SINK_MQTT_QOS from the environment and returns the resolved
// QoS level (0, 1 or 2). It returns DefaultQoS when the variable is unset.
// An invalid value yields a non-nil error so misconfiguration surfaces at
// startup.
//
// The MQTT sink owns its QoS tuning, mirroring how the Kafka sink owns its
// Acks/MaxAttempts knobs: sink-specific settings stay out of the generic
// config package and are not threaded through newPublisher as extra
// parameters. Wiring calls this once at construction and passes the result
// into Config.QoS.
func LoadQoS() (byte, error) {
	s := strings.TrimSpace(os.Getenv("SINK_MQTT_QOS"))
	if s == "" {
		return DefaultQoS, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 || n > 2 {
		return 0, fmt.Errorf("mqtt: invalid SINK_MQTT_QOS %q (want 0, 1 or 2)", s)
	}
	return byte(n), nil
}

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

// mqttPublisher is the subset of paho.Client the publisher needs for the
// publish path, extracted so it can be unit-tested without a real broker.
type mqttPublisher interface {
	Publish(topic string, qos byte, retained bool, payload any) paho.Token
}

// encoder serialises an IDTA payload to the message bytes.
type encoder func(event.IDTAEventPayload) ([]byte, error)

// Config configures the MQTT publisher.
type Config struct {
	// URL is the broker URL (e.g. "tcp://localhost:1883", "ssl://host:8883",
	// "ws://host:9001"). Required.
	URL string
	// Topic is the MQTT topic events are published to. Required.
	Topic string
	// QoS selects the MQTT quality-of-service level (0, 1 or 2), taken
	// as-is by New. The wiring layer populates this from LoadQoS
	// (SINK_MQTT_QOS, default DefaultQoS = at-least-once); direct callers
	// set QoS explicitly.
	QoS byte
	// ClientID is the MQTT client id. When empty a unique per-process id is
	// generated; this keeps parallel adapter pods from kicking each other.
	ClientID string
	// Encoding selects the payload wire encoding. Defaults to EncodingJSON.
	Encoding Encoding
	// Semantics supplies the change-type IRIs. When zero, the values are
	// loaded from the environment via event.LoadChangeTypeSemantics.
	Semantics event.ChangeTypeSemantics
	// Logger receives warnings. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// Publisher implements mirror.Publisher for an MQTT topic. Use New to
// construct one; Close disconnects the underlying client.
type Publisher struct {
	client paho.Client
	pub    mqttPublisher
	topic  string
	qos    byte
	enc    encoder
	sem    event.ChangeTypeSemantics
	log    *slog.Logger
}

// New validates cfg, connects to the broker, and returns a Publisher. The
// connection is established eagerly so misconfigured URLs surface at startup
// rather than on the first Publish. AutoReconnect is enabled so transient
// connection loss is recovered transparently by Paho.
func New(cfg Config) (*Publisher, error) {
	if cfg.URL == "" {
		return nil, errors.New("mqtt: Config.URL is required")
	}
	if cfg.Topic == "" {
		return nil, errors.New("mqtt: Config.Topic is required")
	}
	if err := validateQoS(cfg.QoS); err != nil {
		return nil, err
	}
	enc, err := encoderFor(cfg.Encoding)
	if err != nil {
		return nil, err
	}
	sem := cfg.Semantics
	if sem == (event.ChangeTypeSemantics{}) {
		sem = event.LoadChangeTypeSemantics()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	clientID := cfg.ClientID
	if clientID == "" {
		clientID = fmt.Sprintf("aas-stream-adapter-%d", time.Now().UnixNano())
	}
	opts := paho.NewClientOptions()
	opts.AddBroker(cfg.URL)
	opts.SetClientID(clientID)
	// CleanSession=true: the adapter is a publisher, not a subscriber. There
	// is no inbound queue to resume — the checkpoint store is the adapter's
	// source of truth for stream position, not the broker session.
	opts.SetCleanSession(true)
	// AutoReconnect: Paho re-establishes the session in the background after a
	// connection loss so the next Publish can succeed without restarting the
	// adapter pod.
	opts.SetAutoReconnect(true)
	// ConnectRetry stays false (default): a broker that is unreachable at
	// startup surfaces as a New() error so the orchestrator restarts the pod
	// with backoff, rather than the adapter reporting healthy while Publish
	// blocks indefinitely on a never-established session.
	opts.SetConnectTimeout(30 * time.Second)
	// On a reconnect Paho reuses the same ClientID; surface connection-loss
	// in the adapter log so an operator notices flapping.
	opts.OnConnectionLost = func(_ paho.Client, err error) {
		logger.Warn("mqtt: connection lost", "error", err)
	}
	opts.OnReconnecting = func(_ paho.Client, _ *paho.ClientOptions) {
		logger.Info("mqtt: reconnecting")
	}
	opts.OnConnect = func(_ paho.Client) {
		logger.Info("mqtt: connected", "url", cfg.URL, "client_id", clientID)
	}

	client := paho.NewClient(opts)
	if tok := client.Connect(); tok.WaitTimeout(45 * time.Second) {
		if err := tok.Error(); err != nil {
			// Connect completed with an error (refused, timeout via
			// ConnectTimeout, TLS handshake failure, ...). Disconnect so
			// Paho's connection-attempt goroutine is cleaned up rather than
			// left to time out on its own while the process reports the error.
			client.Disconnect(0)
			return nil, fmt.Errorf("mqtt: connect to %q: %w", cfg.URL, err)
		}
	} else {
		// Safety net: ConnectTimeout (30s) should always complete the token
		// before WaitTimeout (45s) elapses, so this branch is effectively
		// unreachable. Guard against a regression in Paho by still tearing
		// down and surfacing a clear error rather than hanging forever.
		client.Disconnect(250)
		return nil, fmt.Errorf("mqtt: connect to %q timed out", cfg.URL)
	}

	p := &Publisher{
		client: client,
		pub:    client,
		topic:  cfg.Topic,
		qos:    cfg.QoS,
		enc:    enc,
		sem:    sem,
		log:    logger,
	}
	return p, nil
}

// Name implements mirror.Publisher.
func (p *Publisher) Name() string { return SinkName + ":" + p.topic }

// Publish maps ev to the IDTA wire payload, encodes it, and publishes it to
// the configured topic at the configured QoS. It blocks until the broker has
// acknowledged (QoS >= 1) or until the packet has been handed off (QoS 0),
// honoring ctx cancellation. A non-nil error means the event was not accepted
// and the caller must not advance the checkpoint.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, commitID string) error {
	return p.publish(ctx, p.topic, ev, commitID)
}

// PublishTo implements mirror.TopicPublisher: like Publish, but to topic
// instead of the configured default topic. MQTT topics are created implicitly
// on first publish, so routed topics need no provisioning.
func (p *Publisher) PublishTo(ctx context.Context, topic string, ev event.Event, commitID string) error {
	return p.publish(ctx, topic, ev, commitID)
}

// publish is the shared encode-and-publish path of Publish and PublishTo.
func (p *Publisher) publish(ctx context.Context, topic string, ev event.Event, commitID string) error {
	payload, err := event.ToIDTAPayload(ev, p.sem)
	if err != nil {
		return fmt.Errorf("mqtt: map event: %w", err)
	}
	payload.CommitID = commitID
	data, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("mqtt: encode payload: %w", err)
	}

	tok := p.pub.Publish(topic, p.qos, false, data)
	// Paho's Token has no context hook; wait on its Done channel and select
	// on ctx so a shutdown signal aborts the wait. The token still completes
	// later (on ack or on Disconnect), so no goroutine leaks past Close.
	select {
	case <-tok.Done():
		if err := tok.Error(); err != nil {
			return fmt.Errorf("mqtt: publish to topic %q: %w", topic, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("mqtt: publish to topic %q: %w", topic, ctx.Err())
	}
}

// Close disconnects the client, waiting up to 250ms for in-flight packets to
// flush (Paho's quiesce parameter).
func (p *Publisher) Close() error {
	p.client.Disconnect(250)
	return nil
}

// validateQoS rejects values outside the MQTT spec range. QoS 0 is valid;
// LoadQoS applies DefaultQoS when SINK_MQTT_QOS is unset.
func validateQoS(qos byte) error {
	if qos > 2 {
		return fmt.Errorf("mqtt: invalid QoS %d (want 0, 1 or 2)", qos)
	}
	return nil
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
		return nil, fmt.Errorf("mqtt: unknown encoding %q", enc)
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

// Compile-time assertions.
var (
	_ mirror.TopicPublisher = (*Publisher)(nil)
	_ mqttPublisher         = (paho.Client)(nil)
)
