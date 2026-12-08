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
