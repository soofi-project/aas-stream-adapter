//go:build integration

package itest

import (
	"context"
	"fmt"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// StartMQTT boots an Eclipse Mosquitto broker via testcontainers and returns
// the connection URL (e.g. "tcp://localhost:32789"). Mosquitto 2.x denies
// anonymous clients by default, so the container is started with a minimal
// config that re-enables anonymous access on port 1883. The container is
// terminated via t.Cleanup.
func StartMQTT(ctx context.Context, t *testing.T) string {
	t.Helper()

	const config = "allow_anonymous true\nlistener 1883\n"
	req := testcontainers.ContainerRequest{
		Image:        "eclipse-mosquitto:2.0.18",
		ExposedPorts: []string{"1883/tcp"},
		// Write a permissive config over the default file, then run mosquitto
		// against it. The stock image entrypoint just execs mosquitto, so the
		// shell wrapper is the simplest portable way to inject the config.
		Cmd: []string{"/bin/sh", "-c",
			fmt.Sprintf("printf %q > /mosquitto/config/mosquitto.conf && exec mosquitto -c /mosquitto/config/mosquitto.conf", config)},
		// The log line alone is not enough under load: the mapped port can
		// still refuse connections right after it (seen with Rancher Desktop).
		WaitingFor: wait.ForAll(
			wait.ForLog("running"),
			wait.ForListeningPort("1883/tcp"),
		).WithDeadline(30 * time.Second),
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("itest: start mosquitto: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate mosquitto: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("itest: mosquitto host: %v", err)
	}
	port, err := container.MappedPort(ctx, "1883")
	if err != nil {
		t.Fatalf("itest: mosquitto port: %v", err)
	}
	return fmt.Sprintf("tcp://%s:%s", host, port.Port())
}

// SubscribeMQTT connects, subscribes to topic at QoS 0, and returns a channel
// that receives the payload of the next message. The returned cleanup
// unsubscribes and disconnects the subscriber.
//
// Subscribe BEFORE publishing: MQTT delivers a message only to clients that
// are subscribed at the moment of publication (non-retained messages), unlike
// JetStream's at-least-once replay. Callers therefore subscribe, then
// publish, then read from the channel.
func SubscribeMQTT(t *testing.T, brokerURL, topic string) (<-chan []byte, func()) {
	t.Helper()

	opts := paho.NewClientOptions().
		AddBroker(brokerURL).
		SetClientID(fmt.Sprintf("itest-sub-%d", time.Now().UnixNano()))
	sub := paho.NewClient(opts)
	if tok := sub.Connect(); tok.Wait() && tok.Error() != nil {
		t.Fatalf("itest: mqtt subscriber connect: %v", tok.Error())
	}

	ch := make(chan []byte, 1)
	if tok := sub.Subscribe(topic, 0, func(_ paho.Client, m paho.Message) {
		select {
		case ch <- m.Payload():
		default:
		}
	}); tok.Wait() && tok.Error() != nil {
		t.Fatalf("itest: mqtt subscribe to %q: %v", topic, tok.Error())
	}

	cleanup := func() {
		_ = sub.Unsubscribe(topic)
		sub.Disconnect(250)
	}
	return ch, cleanup
}
