//go:build integration

package matrix

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/segmentio/kafka-go"
)

// bridgeFeed is the consumer side of a bridge matrix cell: how many events a
// routed topic has received, and whether a message containing marker (empty:
// any message) is there within a timeout. It is
// the only part of a cell that depends on the sink transport.
type bridgeFeed interface {
	count(topic string) (uint64, error)
	await(topic, marker string, timeout time.Duration) error
}

// natsFeed reads the JetStream stream behind a subject; its value is the URL.
type natsFeed string

func (f natsFeed) count(topic string) (uint64, error) { return countNATSMessages(string(f), topic) }

func (f natsFeed) await(topic, marker string, timeout time.Duration) error {
	_, err := findNATSMessageMatching(string(f), topic,
		func(msg []byte) bool { return bytes.Contains(msg, []byte(marker)) }, timeout)
	return err
}

// mqttFeed keeps every message per topic from one subscription to "#".
// MQTT does not replay, so it must subscribe before the bridge starts.
type mqttFeed struct {
	mu   sync.Mutex
	msgs map[string][][]byte
}

func startMQTTFeed(t *testing.T, brokerURL string) *mqttFeed {
	t.Helper()
	f := &mqttFeed{msgs: map[string][][]byte{}}
	opts := paho.NewClientOptions().
		AddBroker(brokerURL).
		SetClientID(fmt.Sprintf("matrix-feed-%d", time.Now().UnixNano())).
		SetAutoReconnect(false).
		SetConnectionLostHandler(func(_ paho.Client, err error) {
			t.Errorf("matrix: mqtt feed lost its connection, counts are incomplete: %v", err)
		})
	client := paho.NewClient(opts)
	if tok := client.Connect(); tok.Wait() && tok.Error() != nil {
		t.Fatalf("matrix: mqtt feed connect: %v", tok.Error())
	}
	t.Cleanup(func() { client.Disconnect(250) })
	if tok := client.Subscribe("#", 1, func(_ paho.Client, m paho.Message) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.msgs[m.Topic()] = append(f.msgs[m.Topic()], m.Payload())
	}); tok.Wait() && tok.Error() != nil {
		t.Fatalf("matrix: mqtt feed subscribe: %v", tok.Error())
	}
	return f
}

func (f *mqttFeed) count(topic string) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return uint64(len(f.msgs[topic])), nil
}

func (f *mqttFeed) has(topic, marker string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.ContainsFunc(f.msgs[topic], func(msg []byte) bool { return bytes.Contains(msg, []byte(marker)) })
}

func (f *mqttFeed) await(topic, marker string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if f.has(topic, marker) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no message containing %q on %q within %s", marker, topic, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func mqttSinkEnv(brokerURL, cpTopic string) map[string]string {
	return map[string]string{
		"SINK_TYPE":        "mqtt",
		"SINK_URL":         brokerURL,
		"SINK_TOPIC":       "matrix/default",
		"CHECKPOINT_TYPE":  "mqtt",
		"CHECKPOINT_TOPIC": cpTopic,
	}
}

func runBridgeMatrix(t *testing.T, api *BasyxAPI, p *bridgeProc, feed bridgeFeed, cell bridgeCell) {
	t.Helper()
	bridgeWarmup(t, api, p, feed, cell.name)
	for _, sc := range Scenarios {
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runBridgeScenario(t, api, p, feed, sc, cell)
		})
	}
}

// TestBridgeMongoMatrixMQTT runs the S1-S9 catalogue of TestBridgeMongoMatrix
// with MQTT as sink and checkpoint store.
func TestBridgeMongoMatrixMQTT(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	broker := startMQTT(ctx, t)
	feed := startMQTTFeed(t, broker)
	p := startBridge(ctx, t, buildBridge(ctx, t), in.mongoHostURI, "", "", "",
		mqttSinkEnv(broker, "matrix/cp-mongo"))
	runBridgeMatrix(t, NewBasyxAPI(in.basyxURL), p, feed,
		bridgeCell{name: "bridge-mongo-mqtt", expectations: bridgeMongoExpectations})
}

// TestBridgePostgresMatrixMQTT is the PostgreSQL counterpart.
func TestBridgePostgresMatrixMQTT(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	broker := startMQTT(ctx, t)
	feed := startMQTTFeed(t, broker)
	p := startPostgresBridge(ctx, t, buildBridge(ctx, t), stack, "", "", "",
		mqttSinkEnv(broker, "matrix/cp-pg"))
	runBridgeMatrix(t, NewBasyxAPI(stack.basyxURL), p, feed,
		bridgeCell{name: "bridge-pg-mqtt", expectations: bridgePostgresExpectations})
}

// kafkaFeed reads the bridge's routed topics. It counts consumed records, not
// offsets, and reads every partition: a routed topic is created with the
// broker's default partition count (EnsureRoutedTopic), which this harness
// does not pin. A topic the bridge has not created yet counts as empty, and
// the existence check lists all topics instead of naming one, so it cannot
// trigger the broker's topic auto-creation.
type kafkaFeed struct {
	ctx     context.Context
	brokers string
}

func (f kafkaFeed) partitions(topic string) ([]int, error) {
	conn, err := kafka.Dial("tcp", firstBroker(f.brokers))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	all, err := conn.ReadPartitions()
	if err != nil {
		return nil, err
	}
	var out []int
	for _, p := range all {
		if p.Topic == topic {
			out = append(out, p.ID)
		}
	}
	return out, nil
}

func (f kafkaFeed) messages(topic string) ([][]byte, error) {
	parts, err := f.partitions(topic)
	if err != nil {
		return nil, err
	}
	var out [][]byte
	for _, part := range parts {
		r := kafka.NewReader(kafka.ReaderConfig{
			Brokers:   splitBrokers(f.brokers),
			Topic:     topic,
			Partition: part,
			MinBytes:  1,
			MaxBytes:  1 << 20,
			MaxWait:   200 * time.Millisecond,
		})
		if err := r.SetOffset(kafka.FirstOffset); err != nil {
			r.Close()
			return nil, err
		}
		for {
			ctx, cancel := context.WithTimeout(f.ctx, 500*time.Millisecond)
			m, err := r.ReadMessage(ctx)
			cancel()
			if err != nil {
				break
			}
			out = append(out, m.Value)
		}
		r.Close()
	}
	return out, nil
}

func (f kafkaFeed) count(topic string) (uint64, error) {
	msgs, err := f.messages(topic)
	return uint64(len(msgs)), err
}

func (f kafkaFeed) await(topic, marker string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		msgs, err := f.messages(topic)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(msgs, func(m []byte) bool { return bytes.Contains(m, []byte(marker)) }) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no message containing %q on %q within %s", marker, topic, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func kafkaBridgeSinkEnv(brokers, cpTopic string) map[string]string {
	return map[string]string{
		"SINK_TYPE":        "kafka",
		"SINK_URL":         brokers,
		"SINK_TOPIC":       "matrix-default",
		"CHECKPOINT_TYPE":  "kafka",
		"CHECKPOINT_TOPIC": cpTopic,
	}
}

// TestBridgeMongoMatrixKafka runs the S1-S9 catalogue of TestBridgeMongoMatrix
// with Kafka as sink and checkpoint store. Every registration routes to its
// own topic, which the bridge creates on first use.
func TestBridgeMongoMatrixKafka(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	p := startBridge(ctx, t, buildBridge(ctx, t), in.mongoHostURI, "", "", "",
		kafkaBridgeSinkEnv(in.brokers, "matrix-cp-mongo"))
	runBridgeMatrix(t, NewBasyxAPI(in.basyxURL), p, kafkaFeed{ctx: ctx, brokers: in.brokers},
		bridgeCell{name: "bridge-mongo-kafka", expectations: bridgeMongoExpectations})
}

// TestBridgePostgresMatrixKafka is the PostgreSQL counterpart.
func TestBridgePostgresMatrixKafka(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	brokers := startHostKafka(ctx, t)
	p := startPostgresBridge(ctx, t, buildBridge(ctx, t), stack, "", "", "",
		kafkaBridgeSinkEnv(brokers, "matrix-cp-pg"))
	runBridgeMatrix(t, NewBasyxAPI(stack.basyxURL), p, kafkaFeed{ctx: ctx, brokers: brokers},
		bridgeCell{name: "bridge-pg-kafka", expectations: bridgePostgresExpectations})
}
