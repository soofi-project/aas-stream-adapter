// Package mqtt implements mirror.Publisher for an MQTT broker using the
// Eclipse Paho client (github.com/eclipse/paho.mqtt.golang).
//
// Each observed change is mapped to the IDTA wire-format payload
// (event.ToIDTAPayload), encoded (one of the wire encodings of package wire),
// and published to a configurable topic. With QoS 1 or 2, Publish returns nil
// only after the broker has acknowledged the message; a non-nil error means
// the event was not accepted and the caller must not advance the checkpoint.
// QoS 0 is at-most-once: Publish returns once the packet is handed to the
// connection, and a message in flight when the connection drops is lost.
//
// Topic = SINK_TOPIC config value (e.g. "aas/events"). Entity-type separation
// is achieved by running one adapter instance per entity type, each with its
// own SINK_TOPIC — same single-topic-per-instance model as the Kafka and NATS
// sinks. MQTT topics are created implicitly on first publish, so the publisher
// implements no EnsureTopic/EnsureStream hook.
//
// Paho's AutoReconnect is off (see reconnect.go for why). After a connection
// loss the publisher reconnects the same client itself and re-sends the
// message it was waiting on, a few times with backoff. A short outage thus
// costs at most a duplicate. An outage longer than the retry budget makes
// Publish fail: the pipeline stops, and the bridge restarts from its last
// checkpoint.
package mqtt

import (
	"context"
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
	"github.com/soofi-project/aas-stream-adapter/internal/redact"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/wire"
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

// Encoding selects the wire encoding of the published IDTA payload. See
// package wire for the encoders themselves, shared across every sink.
type Encoding = wire.Encoding

const (
	EncodingJSON       = wire.EncodingJSON
	EncodingJSONString = wire.EncodingJSONString
	EncodingJSONBase64 = wire.EncodingJSONBase64
	EncodingJSONBlob   = wire.EncodingJSONBlob
)

// mqttPublisher is the subset of paho.Client the publisher needs for the
// publish path, extracted so it can be unit-tested without a real broker.
type mqttPublisher interface {
	Publish(topic string, qos byte, retained bool, payload any) paho.Token
}

// encoder serialises an IDTA payload to the message bytes.
type encoder = wire.Encoder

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
	rc     *reconnector
	topic  string
	qos    byte
	enc    encoder
	sem    event.ChangeTypeSemantics
	log    *slog.Logger
}

// New validates cfg, connects to the broker, and returns a Publisher. The
// connection is established eagerly so misconfigured URLs surface at startup
// rather than on the first Publish. Paho's AutoReconnect is off; the publisher
// reconnects itself (see reconnect.go).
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
	// AutoReconnect off: Paho's reconnect reports an unacknowledged message as
	// delivered (see reconnect.go). With it off, a loss fails every waiting
	// token, and publish reconnects and re-sends.
	opts.SetAutoReconnect(false)
	// ConnectRetry stays false (default): a broker that is unreachable at
	// startup surfaces as a New() error so the orchestrator restarts the pod
	// with backoff, rather than the adapter reporting healthy while Publish
	// blocks indefinitely on a never-established session.
	opts.SetConnectTimeout(30 * time.Second)
	// A reconnect reuses the same ClientID; surface connection loss in the
	// adapter log so an operator notices flapping.
	opts.OnConnectionLost = func(_ paho.Client, err error) {
		logger.Warn("mqtt: connection lost", "error", err)
	}
	opts.OnConnect = func(_ paho.Client) {
		logger.Info("mqtt: connected", "url", redact.URL(cfg.URL), "client_id", clientID)
	}

	client := paho.NewClient(opts)
	if tok := client.Connect(); tok.WaitTimeout(45 * time.Second) {
		if err := tok.Error(); err != nil {
			// Connect completed with an error (refused, timeout via
			// ConnectTimeout, TLS handshake failure, ...). Disconnect so
			// Paho's connection-attempt goroutine is cleaned up rather than
			// left to time out on its own while the process reports the error.
			client.Disconnect(0)
			return nil, fmt.Errorf("mqtt: connect to %q: %w", redact.URL(cfg.URL), err)
		}
	} else {
		// Safety net: ConnectTimeout (30s) should always complete the token
		// before WaitTimeout (45s) elapses, so this branch is effectively
		// unreachable. Guard against a regression in Paho by still tearing
		// down and surfacing a clear error rather than hanging forever.
		client.Disconnect(250)
		return nil, fmt.Errorf("mqtt: connect to %q timed out", redact.URL(cfg.URL))
	}

	p := &Publisher{
		client: client,
		pub:    client,
		rc:     newReconnector(client, "mqtt", logger),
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
// honoring ctx cancellation. After a connection loss it reconnects and
// re-sends, so the broker may receive the event more than once. A non-nil
// error means the event was not accepted and the caller must not advance the
// checkpoint.
func (p *Publisher) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	return p.publish(ctx, p.topic, ev, env)
}

// PublishTo implements mirror.TopicPublisher: like Publish, but to topic
// instead of the configured default topic. MQTT topics are created implicitly
// on first publish, so routed topics need no provisioning.
func (p *Publisher) PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	return p.publish(ctx, topic, ev, env)
}

// publish is the shared encode-and-publish path of Publish and PublishTo.
func (p *Publisher) publish(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	payload, err := event.ToIDTAPayload(ev, env, p.sem)
	if err != nil {
		return fmt.Errorf("mqtt: map event: %w", err)
	}
	// topic is where this event goes: the routed messageTopic, else the
	// configured default (Part 1 EventPayload.topic).
	payload.Topic = topic
	data, err := p.enc(payload)
	if err != nil {
		return fmt.Errorf("mqtt: encode payload: %w", err)
	}

	// The same message is re-sent on every attempt. The pipeline waits for
	// this call before it sends the next event, so a re-send keeps the order.
	// Paho's Token has no context hook; the reconnector selects on ctx so a
	// shutdown signal aborts the wait. The token still completes later (on
	// ack or on Disconnect), so no goroutine leaks past Close.
	err = p.rc.publish(ctx, func() paho.Token { return p.pub.Publish(topic, p.qos, false, data) })
	if err != nil {
		return fmt.Errorf("mqtt: publish to topic %q: %w", topic, err)
	}
	return nil
}

// Close disconnects the client, waiting up to 250ms for in-flight packets to
// flush (Paho's quiesce parameter).
func (p *Publisher) Close() error {
	p.rc.close(func() { p.client.Disconnect(250) })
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

// Compile-time assertions.
var (
	_ mirror.TopicPublisher = (*Publisher)(nil)
	_ mqttPublisher         = (paho.Client)(nil)
	_ connector             = (paho.Client)(nil)
)
