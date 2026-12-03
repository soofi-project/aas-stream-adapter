package ordering

import (
	"context"
	"fmt"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// mqttRecorder subscribes to one topic at QoS 1 and records arrival order.
//
// QoS 1, not 0, on the subscription: at QoS 0 the broker may drop a message
// under load, and a drop is indistinguishable from the event loss being
// measured. QoS 1 is at-least-once, so it can duplicate instead — a duplicate
// is visible in the stale counter and, unlike a silent drop, cannot be mistaken
// for a publisher defect (see the note in the report).
//
// This only ever *caps* the delivery, though: MQTT delivers at
// min(publish QoS, subscription QoS). Both arms publish at QoS 1: BaSyx Java's
// MQTT repository feature sets no QoS, so Paho's default of 1 applies, and the
// ordering overlay pins the adapter to 1. A subscriber at QoS 0 would see
// every message at QoS 0, which is how an earlier check misread BaSyx' level.
//
// What BaSyx fails to publish never reaches the broker: its client rejects a
// publish while its window of QoS 1 publishes in flight is full, and BaSyx
// only logs the failure. The harness counts those from the BaSyx log
// (RejectCounter), so they are not mistaken for a broker or recorder drop.
//
// Ordering comes from paho's ordered delivery (the default): the handler is
// called from a single goroutine in the order messages arrived, so the recorded
// sequence is the sequence the subscriber saw.
type mqttRecorder struct {
	brokerURL string
	topic     string

	client paho.Client

	mu       sync.Mutex
	messages []RecordedMessage
	err      error
}

func newMQTTRecorder(brokerURL, topic string) *mqttRecorder {
	return &mqttRecorder{brokerURL: brokerURL, topic: topic}
}

func (m *mqttRecorder) Topic() string { return m.topic }

// Start connects and subscribes. Subscribing before the load starts is what
// makes the recording complete: MQTT has no replay, so anything published
// before the subscription is gone.
func (m *mqttRecorder) Start(ctx context.Context) error {
	handler := func(_ paho.Client, msg paho.Message) {
		// MQTT carries no timestamp of its own, so the host clock is not a
		// choice here — it is the only one available, and it is the same clock
		// the ground truth is stamped with.
		at := time.Now()
		payload := append([]byte(nil), msg.Payload()...)
		m.mu.Lock()
		m.messages = append(m.messages, RecordedMessage{Data: payload, At: at})
		m.mu.Unlock()
	}
	opts := paho.NewClientOptions().
		AddBroker(m.brokerURL).
		SetClientID(fmt.Sprintf("ordering-%s-%d", m.topic, time.Now().UnixNano())).
		SetCleanSession(true).
		SetOrderMatters(true).
		SetAutoReconnect(true).
		SetConnectionLostHandler(func(_ paho.Client, err error) {
			m.fail(fmt.Errorf("ordering: mqtt connection to %s lost: %w", m.brokerURL, err))
		})
	// Subscribe from OnConnect, not once after Connect. With a clean session
	// paho does not restore subscriptions across an auto-reconnect, so a
	// single broker hiccup would leave the client connected and silently
	// subscribed to nothing — and the arm would report every subsequent commit
	// as lost, which is exactly the defect the run is trying to measure and
	// would be indistinguishable from it.
	opts.SetOnConnectHandler(func(c paho.Client) {
		if tok := c.Subscribe(m.topic, 1, handler); tok.Wait() && tok.Error() != nil {
			m.fail(fmt.Errorf("ordering: mqtt subscribe %s: %w", m.topic, tok.Error()))
		}
	})

	client := paho.NewClient(opts)
	tok := client.Connect()
	if !tok.WaitTimeout(connectTimeout(ctx)) {
		return fmt.Errorf("ordering: mqtt connect %s: timed out", m.brokerURL)
	}
	if tok.Error() != nil {
		return fmt.Errorf("ordering: mqtt connect %s: %w", m.brokerURL, tok.Error())
	}
	m.client = client

	// OnConnect ran synchronously inside Connect, so a subscribe failure is
	// already recorded and must not be left for the sweep to trip over.
	if err := m.Err(); err != nil {
		client.Disconnect(250)
		return err
	}
	return nil
}

// connectTimeout bounds the connect handshake. paho's Token.Wait blocks
// forever, and the documented invocation runs `go test -timeout 0`, so an
// unreachable broker would hang the run with no output at all.
func connectTimeout(ctx context.Context) time.Duration {
	const def = 30 * time.Second
	deadline, ok := ctx.Deadline()
	if !ok {
		return def
	}
	if remaining := time.Until(deadline); remaining < def {
		return remaining
	}
	return def
}

func (m *mqttRecorder) fail(err error) {
	m.mu.Lock()
	if m.err == nil {
		m.err = err
	}
	m.mu.Unlock()
}

func (m *mqttRecorder) Messages() []RecordedMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]RecordedMessage(nil), m.messages...)
}

func (m *mqttRecorder) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}

func (m *mqttRecorder) Close() error {
	if m.client != nil {
		_ = m.client.Unsubscribe(m.topic)
		m.client.Disconnect(250)
	}
	return nil
}
