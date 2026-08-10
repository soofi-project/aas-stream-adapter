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
// QoS 1, not 0: at QoS 0 the broker may drop a message under load, and a drop
// is indistinguishable from the event loss being measured. QoS 1 is
// at-least-once, so it can duplicate instead — a duplicate is visible in the
// stale counter and, unlike a silent drop, cannot be mistaken for a
// publisher defect (see the note in the report).
//
// Ordering comes from paho's ordered delivery (the default): the handler is
// called from a single goroutine in the order messages arrived, so the recorded
// sequence is the sequence the subscriber saw.
type mqttRecorder struct {
	brokerURL string
	topic     string

	client paho.Client

	mu       sync.Mutex
	messages [][]byte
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
	opts := paho.NewClientOptions().
		AddBroker(m.brokerURL).
		SetClientID(fmt.Sprintf("ordering-%s-%d", m.topic, time.Now().UnixNano())).
		SetCleanSession(true).
		SetOrderMatters(true).
		SetAutoReconnect(true).
		SetConnectionLostHandler(func(_ paho.Client, err error) {
			m.fail(fmt.Errorf("ordering: mqtt connection to %s lost: %w", m.brokerURL, err))
		})
	client := paho.NewClient(opts)
	if tok := client.Connect(); tok.Wait() && tok.Error() != nil {
		return fmt.Errorf("ordering: mqtt connect %s: %w", m.brokerURL, tok.Error())
	}
	m.client = client

	tok := client.Subscribe(m.topic, 1, func(_ paho.Client, msg paho.Message) {
		payload := append([]byte(nil), msg.Payload()...)
		m.mu.Lock()
		m.messages = append(m.messages, payload)
		m.mu.Unlock()
	})
	if tok.Wait() && tok.Error() != nil {
		client.Disconnect(250)
		return fmt.Errorf("ordering: mqtt subscribe %s: %w", m.topic, tok.Error())
	}
	_ = ctx
	return nil
}

func (m *mqttRecorder) fail(err error) {
	m.mu.Lock()
	if m.err == nil {
		m.err = err
	}
	m.mu.Unlock()
}

func (m *mqttRecorder) Messages() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]byte(nil), m.messages...)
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
