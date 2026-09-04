package mqtt

// CheckpointStore implements mirror.CheckpointStore against MQTT retained
// messages. Each source is a distinct topic "<prefix>/<source>"; Store publishes
// the checkpoint bytes as a retained message at QoS 1, Load reads the latest
// retained message back. The retained flag is what makes this work — the broker
// keeps the last published value per topic and delivers it to any future
// subscriber, which is exactly the MQTT analogue of Kafka's compacted topic and
// NATS KV with History:1.
//
// No EnsureTopic hook: MQTT topics are implicit, there is nothing to create
// ahead of time. The run() composition root skips the checkpointProvisioner
// branch because this store does not implement that optional interface.
//
// The store owns its own Paho client. The publisher's client has
// CleanSession=true and is tuned for the publish path; Load needs a transient
// Subscribe/Unsubscribe cycle and isolating it keeps each client's
// responsibility single-purpose.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// DefaultCheckpointTopicPrefix is the topic prefix used when
// CheckpointConfig.TopicPrefix is empty. The full topic per source is
// "<DefaultCheckpointTopicPrefix>/<source>".
//
// MQTT uses '/' as the hierarchy separator (in contrast to Kafka checkpoint
// topic names which use dots, and the NATS KV bucket name which uses dashes
// because bucket names may not contain dots): each broker uses its own
// idiomatic separator for checkpoint storage.
const DefaultCheckpointTopicPrefix = "aas-stream-adapter/checkpoints"

// defaultLoadTimeout is applied when CheckpointConfig.LoadTimeout is zero.
//
// Mosquitto delivers a retained message on subscribe in microseconds (in-process
// hand-off), so five seconds is generous slack for a degraded or remote broker.
// When the timeout elapses without a message, Load returns (nil, nil) — the
// documented first-start contract.
const defaultLoadTimeout = 5 * time.Second

// defaultTopicPrefix returns cfg when non-empty, otherwise DefaultCheckpointTopicPrefix.
// Extracted so the defaulting is unit-testable without a real MQTT connection
// (NewCheckpointStore dials eagerly, mirroring the NATS counterpart).
func defaultTopicPrefix(cfg string) string {
	if cfg == "" {
		return DefaultCheckpointTopicPrefix
	}
	return cfg
}

// mqttSubscriber is the subset of paho.Client the load path needs, extracted so
// Load is unit-testable with an in-memory fake without a real broker. The
// publisher's mqttPublisher interface is reused for the store path.
type mqttSubscriber interface {
	Subscribe(topic string, qos byte, callback paho.MessageHandler) paho.Token
	Unsubscribe(topics ...string) paho.Token
}

// CheckpointConfig configures the MQTT retained-message checkpoint store.
type CheckpointConfig struct {
	// URL is the broker URL (e.g. "tcp://localhost:1883", "ssl://host:8883",
	// "ws://host:9001"). Required.
	URL string
	// TopicPrefix is the MQTT topic prefix the store publishes retained
	// messages under. The full topic is "<TopicPrefix>/<source>". Empty means
	// DefaultCheckpointTopicPrefix.
	TopicPrefix string
	// Source is the source identifier appended to TopicPrefix — the
	// SourceAdapter.Name() of the source whose position is being checkpointed.
	// Required.
	Source string
	// LoadTimeout is the maximum time Load waits for the broker to deliver a
	// retained message before concluding none exists (first start). Zero means
	// defaultLoadTimeout.
	LoadTimeout time.Duration
	// Logger receives debug/warning output. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// CheckpointStore implements mirror.CheckpointStore against MQTT retained
// messages. Use NewCheckpointStore to construct one; Close disconnects the
// underlying client.
type CheckpointStore struct {
	client  paho.Client
	sub     mqttSubscriber
	pub     mqttPublisher
	topic   string
	timeout time.Duration
	log     *slog.Logger
}

// NewCheckpointStore validates cfg, connects to the broker, and returns a
// CheckpointStore ready for Load and Store. The connection is established
// eagerly so misconfigured URLs surface at startup rather than on the first
// use, mirroring the publisher's constructor.
func NewCheckpointStore(cfg CheckpointConfig) (*CheckpointStore, error) {
	if cfg.URL == "" {
		return nil, errors.New("mqtt: CheckpointConfig.URL is required")
	}
	if cfg.Source == "" {
		return nil, errors.New("mqtt: CheckpointConfig.Source is required")
	}
	prefix := defaultTopicPrefix(cfg.TopicPrefix)
	timeout := cfg.LoadTimeout
	if timeout == 0 {
		timeout = defaultLoadTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	// ClientID: '/' and spaces are discouraged in MQTT ClientIDs (Mosquitto
	// rejects '/'); the source name may contain either, so sanitize before
	// embedding. A timestamp keeps parallel adapter pods from evicting each
	// other on the broker.
	clientID := fmt.Sprintf("aas-stream-adapter-cp-%s-%d", sanitizeForClientID(cfg.Source), time.Now().UnixNano())
	opts := paho.NewClientOptions()
	opts.AddBroker(cfg.URL)
	opts.SetClientID(clientID)
	// CleanSession=true: Load is a transient subscribe-and-unsubscribe; there
	// is no inbound queue to resume between calls.
	opts.SetCleanSession(true)
	opts.SetAutoReconnect(true)
	opts.SetConnectTimeout(30 * time.Second)
	opts.OnConnectionLost = func(_ paho.Client, err error) {
		logger.Warn("mqtt checkpoint: connection lost", "error", err)
	}
	opts.OnReconnecting = func(_ paho.Client, _ *paho.ClientOptions) {
		logger.Info("mqtt checkpoint: reconnecting")
	}
	opts.OnConnect = func(_ paho.Client) {
		logger.Info("mqtt checkpoint: connected", "url", cfg.URL, "client_id", clientID)
	}

	client := paho.NewClient(opts)
	if tok := client.Connect(); tok.WaitTimeout(45 * time.Second) {
		if err := tok.Error(); err != nil {
			client.Disconnect(0)
			return nil, fmt.Errorf("mqtt: checkpoint store connect to %q: %w", cfg.URL, err)
		}
	} else {
		// See publisher.New for the rationale: ConnectTimeout should always
		// fire before WaitTimeout, this branch guards against a Paho
		// regression by tearing down and surfacing a clear error.
		client.Disconnect(250)
		return nil, fmt.Errorf("mqtt: checkpoint store connect to %q timed out", cfg.URL)
	}

	return &CheckpointStore{
		client:  client,
		sub:     client,
		pub:     client,
		topic:   prefix + "/" + cfg.Source,
		timeout: timeout,
		log:     logger,
	}, nil
}

// sanitizeForClientID replaces characters that are discouraged in MQTT ClientIDs
// (Mosquitto rejects '/' specifically) with '-'. The source name may carry a
// slash (e.g. "mongodb/aas-repo") so the substitution keeps the generated ID
// valid without changing the topic layout (which uses the raw source).
func sanitizeForClientID(s string) string {
	return strings.NewReplacer("/", "-", " ", "-").Replace(s)
}

// Load returns the last checkpoint stored for this source, or nil if none has
// been stored yet (first start → live tail).
//
// Load subscribes to the source's checkpoint topic, waits up to LoadTimeout
// for the broker to deliver the retained message (if any), and unsubscribes.
// Mosquitto delivers a retained message immediately on subscribe when one
// exists for the topic; the timeout covers the broker round-trip and is not
// normally hit in practice. When no message arrives within the timeout, Load
// returns (nil, nil).
func (s *CheckpointStore) Load(ctx context.Context) (mirror.Checkpoint, error) {
	// A single deadline bounds the whole call — the SUBACK wait and the
	// retained-message wait share it rather than each getting their own
	// s.timeout window, so a slow-but-healthy SUBACK cannot silently double
	// Load's worst-case latency past the timeout its doc promises.
	waitCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// Buffered to size 1 so the Paho callback never blocks trying to deliver
	// the retained payload: it fires exactly once from the broker's subscribe
	// response, and the select below drains it before returning.
	done := make(chan []byte, 1)
	// waitCtx always has a deadline (context.WithTimeout above), so the ok is
	// always true; time.Until turns it back into the remaining duration
	// WaitTimeout needs.
	deadline, _ := waitCtx.Deadline()
	subscribeTimeout := time.Until(deadline)
	if tok := s.sub.Subscribe(s.topic, 0, func(_ paho.Client, m paho.Message) {
		select {
		// Copy: the callback owns m.Payload() for its duration; the caller
		// may outlive the message after Unsubscribe.
		case done <- append([]byte(nil), m.Payload()...):
		default:
		}
	}); !tok.WaitTimeout(subscribeTimeout) {
		return nil, fmt.Errorf("mqtt: subscribe to checkpoint topic %q timed out", s.topic)
	} else if err := tok.Error(); err != nil {
		return nil, fmt.Errorf("mqtt: subscribe to checkpoint topic %q: %w", s.topic, err)
	}
	defer func() {
		_ = s.sub.Unsubscribe(s.topic)
	}()

	select {
	case payload := <-done:
		s.log.Debug("checkpoint loaded", "topic", s.topic)
		return mirror.Checkpoint(payload), nil
	case <-waitCtx.Done():
		// Distinguish "outer ctx cancelled" (real failure) from "our timeout
		// elapsed without a retained message" (first start, normal).
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("mqtt: load checkpoint from %q: %w", s.topic, err)
		}
		s.log.Debug("no checkpoint found within timeout", "topic", s.topic, "timeout", s.timeout)
		return nil, nil
	}
}

// Store publishes cp as a retained message to the source's topic at QoS 1 and
// returns only after the broker has acknowledged (PUBACK). A non-nil error
// means the checkpoint was not accepted and the caller must not advance its
// stream position. The retained flag is what makes the value survive a broker
// restart and reach a future Load — without it, the message would be discarded
// as soon as no subscriber is connected at publish time.
func (s *CheckpointStore) Store(ctx context.Context, cp mirror.Checkpoint) error {
	tok := s.pub.Publish(s.topic, 1, true, []byte(cp))
	// Paho's Token has no context hook; mirror the publisher's select-on-Done
	// pattern so a shutdown signal aborts the wait. The token still completes
	// later (on ack or on Disconnect), so no goroutine leaks past Close.
	select {
	case <-tok.Done():
		if err := tok.Error(); err != nil {
			return fmt.Errorf("mqtt: store checkpoint to %q: %w", s.topic, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("mqtt: store checkpoint to %q: %w", s.topic, ctx.Err())
	}
}

// Close disconnects the underlying client, waiting up to 250ms for in-flight
// packets to flush (Paho's quiesce parameter).
func (s *CheckpointStore) Close() error {
	s.client.Disconnect(250)
	return nil
}

// Compile-time assertions.
var _ mirror.CheckpointStore = (*CheckpointStore)(nil)
var _ mqttSubscriber = (paho.Client)(nil)
