package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// fakeSubscriber implements mqttSubscriber for unit tests. The retained payload
// is delivered to the Subscribe callback (if any) on a best-effort schedule
// that models the broker's "deliver on subscribe" semantics.
type fakeSubscriber struct {
	// retained is the payload delivered when a retained message exists for the
	// topic. nil/empty means no retained message — Subscribe succeeds but the
	// callback never fires.
	retained []byte
	// subErr, when non-nil, is returned by Subscribe.
	subErr error
	// unsubbed records whether Unsubscribe was called.
	unsubbed bool
	// deliverAfter blocks the callback goroutine for the given duration before
	// delivering the payload. Zero means immediate.
	deliverAfter time.Duration
}

func (f *fakeSubscriber) Subscribe(topic string, _ byte, cb paho.MessageHandler) paho.Token {
	if f.subErr != nil {
		// Subscribe token completed with an error: close done so WaitTimeout
		// returns true and the caller observes tok.Error().
		tok := &fakeToken{err: f.subErr, done: make(chan struct{})}
		close(tok.done)
		return tok
	}
	if len(f.retained) > 0 {
		// Simulate the broker's retained-message delivery on subscribe.
		go func() {
			if f.deliverAfter > 0 {
				time.Sleep(f.deliverAfter)
			}
			cb(nil, &fakeMessage{payload: append([]byte(nil), f.retained...), retained: true})
		}()
	}
	return newDoneToken()
}

func (f *fakeSubscriber) Unsubscribe(_ ...string) paho.Token {
	f.unsubbed = true
	return newDoneToken()
}

// fakeMessage implements paho.Message for the retained-payload delivery path.
type fakeMessage struct {
	payload  []byte
	retained bool
}

func (m *fakeMessage) Duplicate() bool   { return false }
func (m *fakeMessage) Qos() byte         { return 0 }
func (m *fakeMessage) Retained() bool    { return m.retained }
func (m *fakeMessage) Topic() string     { return "" }
func (m *fakeMessage) MessageID() uint16 { return 0 }
func (m *fakeMessage) Payload() []byte   { return m.payload }
func (m *fakeMessage) Ack()              {}

// testStore constructs a CheckpointStore wired to the given fakes, bypassing
// the real Paho connection that NewCheckpointStore would establish.
func testStore(sub mqttSubscriber, pub mqttPublisher, topic string, timeout time.Duration) *CheckpointStore {
	return &CheckpointStore{
		sub:     sub,
		pub:     pub,
		topic:   topic,
		timeout: timeout,
		log:     slog.Default(),
	}
}

// On first start no retained message exists for the topic; Load must return
// (nil, nil) once its timeout elapses and must have Unsubscribed.
func TestLoadReturnsNilOnFirstStart(t *testing.T) {
	sub := &fakeSubscriber{} // no retained payload
	s := testStore(sub, &fakePublisher{}, "aas-stream-adapter/checkpoints/src-a", 20*time.Millisecond)

	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cp != nil {
		t.Errorf("Load = %q, want nil for a topic without a retained message", cp)
	}
	if !sub.unsubbed {
		t.Error("Load did not Unsubscribe before returning")
	}
}

// When a retained message exists, Load returns its bytes.
func TestLoadReturnsRetainedPayload(t *testing.T) {
	want := []byte("resume-token-xyz")
	sub := &fakeSubscriber{retained: want}
	s := testStore(sub, &fakePublisher{}, "aas-stream-adapter/checkpoints/src-a", time.Second)

	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(cp) != string(want) {
		t.Errorf("Load = %q, want %q", cp, want)
	}
}

// The returned checkpoint must not alias the broker message's buffer (the
// callback delivers a copy, but Load must hand back a slice the caller can
// mutate without affecting the retained value across calls).
func TestLoadCopiesPayload(t *testing.T) {
	sub := &fakeSubscriber{retained: []byte("original")}
	s := testStore(sub, &fakePublisher{}, "aas-stream-adapter/checkpoints/src-a", time.Second)

	cp, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// Mutate the returned checkpoint; the retained payload seen by a second
	// Load must be unaffected.
	cp[0] = 'X'

	cp2, err := s.Load(context.Background())
	if err != nil {
		t.Fatalf("second Load: %v", err)
	}
	if string(cp2) != "original" {
		t.Errorf("second Load = %q, want %q (caller mutated the first result)", cp2, "original")
	}
}

// A cancelled outer ctx must surface as a Load error, not as a silent "no
// checkpoint" — the pipeline would otherwise live-tail and re-deliver events
// when the real cause is a shutdown signal.
func TestLoadPropagatesContextCancellation(t *testing.T) {
	// Retained set but delivery delayed past the test's scope so the timeout
	// of Load is never the cause of the return; ctx is.
	sub := &fakeSubscriber{retained: []byte("late"), deliverAfter: 100 * time.Millisecond}
	s := testStore(sub, &fakePublisher{}, "aas-stream-adapter/checkpoints/src-a", 30*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled → Load must return immediately

	_, err := s.Load(ctx)
	if err == nil {
		t.Fatal("Load returned nil error, want a context-cancelled error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Load error = %v, want it to wrap context.Canceled", err)
	}
}

// Subscribe failure must propagate; Load must not retry or mask the error.
func TestLoadPropagatesSubscribeError(t *testing.T) {
	wantErr := errors.New("broker refused subscription")
	sub := &fakeSubscriber{subErr: wantErr}
	s := testStore(sub, &fakePublisher{}, "aas-stream-adapter/checkpoints/src-a", time.Second)

	_, err := s.Load(context.Background())
	if !errors.Is(err, wantErr) {
		t.Fatalf("Load error = %v, want it to wrap %v", err, wantErr)
	}
}

// Store must publish at QoS 1 with retained=true on the source's topic, then
// return nil once the broker has acked.
func TestStorePublishesRetainedAtQoS1(t *testing.T) {
	fake := &fakePublisher{}
	s := testStore(&fakeSubscriber{}, fake, "aas-stream-adapter/checkpoints/src-a", time.Second)

	if err := s.Store(context.Background(), mirror.Checkpoint("token-9")); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if len(fake.calls) != 1 {
		t.Fatalf("expected 1 published call, got %d", len(fake.calls))
	}
	c := fake.calls[0]
	if c.topic != "aas-stream-adapter/checkpoints/src-a" {
		t.Errorf("published to topic %q, want the source's checkpoint topic", c.topic)
	}
	if c.qos != 1 {
		t.Errorf("published with QoS %d, want 1 (durable)", c.qos)
	}
	if !c.retained {
		t.Error("published with retained=false, want true (the broker must remember the last value)")
	}
	if string(c.payload) != "token-9" {
		t.Errorf("published payload %q, want %q", c.payload, "token-9")
	}
}

// Store must propagate the token's error so the caller does not advance the
// checkpoint past a value the broker never accepted.
func TestStorePropagatesPublishError(t *testing.T) {
	wantErr := errors.New("broker unavailable")
	errToken := &fakeToken{err: wantErr, done: make(chan struct{})}
	close(errToken.done)
	fake := &fakePublisher{token: errToken}
	s := testStore(&fakeSubscriber{}, fake, "aas-stream-adapter/checkpoints/src-a", time.Second)

	err := s.Store(context.Background(), mirror.Checkpoint("token"))
	if !errors.Is(err, wantErr) {
		t.Fatalf("Store error = %v, want it to wrap %v", err, wantErr)
	}
}

// When ctx is cancelled before the broker acks, Store must return a
// ctx-cancelled error so the caller treats the checkpoint as not-stored.
func TestStoreHonorsContextCancellation(t *testing.T) {
	neverDone := make(chan struct{})
	fake := &fakePublisher{token: &fakeToken{done: neverDone}}
	s := testStore(&fakeSubscriber{}, fake, "aas-stream-adapter/checkpoints/src-a", time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := s.Store(ctx, mirror.Checkpoint("token"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Store error = %v, want it to wrap context.Canceled", err)
	}
}

// defaultTopicPrefix must fall back to the documented default when empty and
// pass through a non-empty value as-is. Extracted from NewCheckpointStore for
// the same reason as the NATS counterpart: NewCheckpointStore dials eagerly.
func TestDefaultTopicPrefix(t *testing.T) {
	if got := defaultTopicPrefix(""); got != DefaultCheckpointTopicPrefix {
		t.Errorf("defaultTopicPrefix(\"\") = %q, want %q", got, DefaultCheckpointTopicPrefix)
	}
	if got := defaultTopicPrefix("custom/prefix"); got != "custom/prefix" {
		t.Errorf("defaultTopicPrefix(\"custom/prefix\") = %q, want %q", got, "custom/prefix")
	}
}

// sanitizeForClientID must strip '/' and spaces, which Mosquitto rejects in
// ClientIDs, while leaving the source name itself untouched (the topic layout
// uses the raw value).
func TestSanitizeForClientID(t *testing.T) {
	cases := []struct{ in, want string }{
		{"mongodb-aas-repo", "mongodb-aas-repo"},
		{"mongodb/aas-repo", "mongodb-aas-repo"},
		{"mongo aas", "mongo-aas"},
	}
	for _, tc := range cases {
		if got := sanitizeForClientID(tc.in); got != tc.want {
			t.Errorf("sanitizeForClientID(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// NewCheckpointStore validates URL and Source before any network I/O, so these
// paths are testable without a broker.
func TestNewCheckpointStoreRejectsInvalidConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  CheckpointConfig
		want string
	}{
		{"missing URL", CheckpointConfig{Source: "s"}, "CheckpointConfig.URL is required"},
		{"missing Source", CheckpointConfig{URL: "tcp://localhost:1883"}, "CheckpointConfig.Source is required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewCheckpointStore(tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("NewCheckpointStore(%+v) error = %v, want it to contain %q", tc.cfg, err, tc.want)
			}
		})
	}
}
