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
// Load and Store never report success they cannot back: Store returns nil
// only on the broker's PUBACK, and Load returns (nil, nil) only when the
// broker has confirmed that no checkpoint exists. Like the publisher, the
// client runs with Paho's AutoReconnect off and reconnects itself (see
// reconnect.go).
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
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/redact"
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
// Against Mosquitto, Load completes in under a millisecond, so five seconds is
// generous slack for a degraded or remote broker. When the timeout elapses
// before the broker has answered, Load fails rather than guess.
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
	// LoadTimeout is the maximum time Load waits for the broker to answer.
	// Zero means defaultLoadTimeout.
	LoadTimeout time.Duration
	// Logger receives debug/warning output. Defaults to slog.Default() when nil.
	Logger *slog.Logger
}

// CheckpointStore implements mirror.CheckpointStore against MQTT retained
// messages. Use NewCheckpointStore to construct one; Close disconnects the
// underlying client.
type CheckpointStore struct {
	client paho.Client
	sub    mqttSubscriber
	pub    mqttPublisher
	rc     *reconnector
	topic  string
	// markerPrefix starts every load marker of this store; Load appends a
	// per-call counter.
	markerPrefix string
	loads        atomic.Uint64
	timeout      time.Duration
	log          *slog.Logger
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
	// AutoReconnect off, as in the publisher: Store must not report a
	// checkpoint as stored before its PUBACK (see reconnect.go).
	opts.SetAutoReconnect(false)
	opts.SetConnectTimeout(30 * time.Second)
	opts.OnConnectionLost = func(_ paho.Client, err error) {
		logger.Warn("mqtt checkpoint: connection lost", "error", err)
	}
	opts.OnConnect = func(_ paho.Client) {
		logger.Info("mqtt checkpoint: connected", "url", redact.URL(cfg.URL), "client_id", clientID)
	}

	client := paho.NewClient(opts)
	if tok := client.Connect(); tok.WaitTimeout(45 * time.Second) {
		if err := tok.Error(); err != nil {
			client.Disconnect(0)
			return nil, fmt.Errorf("mqtt: checkpoint store connect to %q: %w", redact.URL(cfg.URL), err)
		}
	} else {
		// See publisher.New for the rationale: ConnectTimeout should always
		// fire before WaitTimeout, this branch guards against a Paho
		// regression by tearing down and surfacing a clear error.
		client.Disconnect(250)
		return nil, fmt.Errorf("mqtt: checkpoint store connect to %q timed out", redact.URL(cfg.URL))
	}

	return &CheckpointStore{
		client:       client,
		sub:          client,
		pub:          client,
		rc:           newReconnector(client, "mqtt checkpoint", logger),
		topic:        prefix + "/" + cfg.Source,
		markerPrefix: "aas-stream-adapter-load-marker/" + clientID + "/",
		timeout:      timeout,
		log:          logger,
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
// Load must tell "no checkpoint" apart from "no answer yet": taking the second
// for the first would start the source live and skip everything since the
// last checkpoint. So Load does not wait for a silence. It subscribes to the
// checkpoint topic at QoS 1 and then publishes a non-retained marker to that
// same topic. The broker sends a stored checkpoint as part of the
// subscription, flagged retained, and forwards the marker afterwards, flagged
// not retained; a non-retained publish leaves the retained value in place.
// Paho hands messages to the handler in order (OrderMatters, its default).
// When the marker arrives, a stored checkpoint has arrived before it. That
// order is a property of the broker, not one MQTT promises: the broker must
// send retained messages as part of the subscription, before it forwards
// later publishes. Mosquitto does; measured against 2.0.18, in 200 of 200
// loads the checkpoint came first, and the retained value survived the
// markers. Load needs read and write on the checkpoint topic and nothing on
// any other topic.
//
// One store per source is assumed. A first checkpoint that another process
// stores for the same source while this Load runs arrives as a live,
// non-retained message and is not taken.
//
// Without the marker within LoadTimeout, Load returns an error, never
// (nil, nil). That covers a broker that grants the subscription and then
// delivers nothing: Mosquitto 2.0.18 grants (QoS 1) a subscription its ACL
// denies reading.
// A broker without persistence loses retained checkpoints on its restart;
// that is a deployment matter (Mosquitto: persistence true).
func (s *CheckpointStore) Load(ctx context.Context) (mirror.Checkpoint, error) {
	// A single deadline bounds the whole call: reconnect, SUBACK, the
	// marker's PUBACK and the marker's delivery share it.
	waitCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	fail := func(step string, err error) (mirror.Checkpoint, error) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		}
		return nil, fmt.Errorf("mqtt: load checkpoint from %q: %s: %w", s.topic, step, err)
	}
	if err := s.rc.ensureWithin(waitCtx); err != nil {
		return fail("connect", err)
	}

	// The marker names this client and call, so neither a checkpoint value
	// nor a marker left over from an earlier Load can end this one.
	marker := s.markerPrefix + strconv.FormatUint(s.loads.Add(1), 10)
	// Buffered to size 1 so the Paho callback never blocks: a topic has at
	// most one retained message, and the marker is matched once.
	cpCh := make(chan []byte, 1)
	markerCh := make(chan struct{}, 1)
	handler := func(_ paho.Client, m paho.Message) {
		if m.Retained() {
			select {
			// Copy: the callback owns m.Payload() for its duration; the
			// caller may outlive the message after Unsubscribe.
			case cpCh <- append([]byte(nil), m.Payload()...):
			default:
			}
			return
		}
		if string(m.Payload()) == marker {
			select {
			case markerCh <- struct{}{}:
			default:
			}
		}
	}

	tok := s.sub.Subscribe(s.topic, 1, handler)
	// Unsubscribe even if the SUBACK never comes: Paho has already queued the
	// SUBSCRIBE and registered the handler. After the marker the connection
	// is known to work, so Load unsubscribes before it returns. On a failure
	// path it does not wait: on a stalled connection Paho's Unsubscribe can
	// block for its write timeout, and Load must keep to LoadTimeout.
	answered := false
	defer func() {
		if answered {
			_ = s.sub.Unsubscribe(s.topic)
		} else {
			go s.sub.Unsubscribe(s.topic)
		}
	}()
	select {
	case <-tok.Done():
		if err := tok.Error(); err != nil {
			return fail("subscribe", err)
		}
		// Paho records a refusal (SUBACK 0x80) in the token's result, not as
		// its error.
		if r, ok := tok.(interface{ Result() map[string]byte }); ok {
			if code, ok := r.Result()[s.topic]; ok && code >= 0x80 {
				return fail("subscribe", fmt.Errorf("broker refused the subscription (SUBACK 0x%02x)", code))
			}
		}
	case <-waitCtx.Done():
		return fail("subscribe", waitCtx.Err())
	}
	pub := s.pub.Publish(s.topic, 1, false, []byte(marker))
	select {
	case <-pub.Done():
		if err := pub.Error(); err != nil {
			return fail("publish load marker", err)
		}
	case <-waitCtx.Done():
		return fail("publish load marker", waitCtx.Err())
	}

	select {
	case <-markerCh:
		answered = true
	case <-waitCtx.Done():
		return fail("wait for load marker", waitCtx.Err())
	}
	select {
	case payload := <-cpCh:
		s.log.Debug("checkpoint loaded", "topic", s.topic)
		return mirror.Checkpoint(payload), nil
	default:
		s.log.Debug("no checkpoint stored", "topic", s.topic)
		return nil, nil
	}
}

// Store publishes cp as a retained message to the source's topic at QoS 1 and
// returns only after the broker has acknowledged (PUBACK). After a connection
// loss it reconnects and re-sends, a few times with backoff. A non-nil error
// means the checkpoint was not accepted and the caller must not advance its
// stream position. The retained flag is what makes the value survive a broker
// restart and reach a future Load — without it, the message would be discarded
// as soon as no subscriber is connected at publish time.
func (s *CheckpointStore) Store(ctx context.Context, cp mirror.Checkpoint) error {
	data := []byte(cp)
	if err := s.rc.publish(ctx, func() paho.Token { return s.pub.Publish(s.topic, 1, true, data) }); err != nil {
		return fmt.Errorf("mqtt: store checkpoint to %q: %w", s.topic, err)
	}
	return nil
}

// Close disconnects the underlying client, waiting up to 250ms for in-flight
// packets to flush (Paho's quiesce parameter).
func (s *CheckpointStore) Close() error {
	s.rc.close(func() { s.client.Disconnect(250) })
	return nil
}

// Compile-time assertions.
var _ mirror.CheckpointStore = (*CheckpointStore)(nil)
var _ mqttSubscriber = (paho.Client)(nil)
