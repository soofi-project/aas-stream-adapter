//go:build integration

package itest

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"
)

// StartKafka boots a single-node Kafka (KRaft, no ZooKeeper) broker and returns
// its bootstrap address suitable for kafka.New / kafka.NewCheckpointStore.
//
// The container is terminated via t.Cleanup.
func StartKafka(ctx context.Context, t *testing.T) string {
	t.Helper()

	container, err := kafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("itest: start kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate kafka: %v", err)
		}
	})

	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("itest: kafka brokers: %v", err)
	}
	return strings.Join(brokers, ",")
}

// StartKafkaWithMaxMessageBytes is StartKafka with the broker's
// message.max.bytes raised to maxBytes (the broker default is about 1 MiB).
func StartKafkaWithMaxMessageBytes(ctx context.Context, t *testing.T, maxBytes int) string {
	t.Helper()

	container, err := kafka.Run(ctx, "confluentinc/confluent-local:7.5.0",
		testcontainers.WithEnv(map[string]string{"KAFKA_MESSAGE_MAX_BYTES": strconv.Itoa(maxBytes)}))
	if err != nil {
		t.Fatalf("itest: start kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate kafka: %v", err)
		}
	})

	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("itest: kafka brokers: %v", err)
	}
	return strings.Join(brokers, ",")
}

// StartKafkaPausable is StartKafka with pause and unpause, which freeze and
// resume the broker container (docker pause): its port stays open but the
// broker answers nothing, so a publish runs into its own timeout, as against
// a hung broker. unpause is idempotent and also runs at cleanup, before the
// container is terminated.
func StartKafkaPausable(ctx context.Context, t *testing.T) (brokers string, pause, unpause func()) {
	t.Helper()

	container, err := kafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("itest: start kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate kafka: %v", err)
		}
	})
	dc, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatalf("itest: docker client: %v", err)
	}
	t.Cleanup(func() { _ = dc.Close() })

	id := container.GetContainerID()
	var mu sync.Mutex
	paused := false
	pause = func() {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if paused {
			return
		}
		if _, err := dc.ContainerPause(context.Background(), id, client.ContainerPauseOptions{}); err != nil {
			t.Fatalf("itest: pause kafka: %v", err)
		}
		paused = true
	}
	unpause = func() {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if !paused {
			return
		}
		if _, err := dc.ContainerUnpause(context.Background(), id, client.ContainerUnpauseOptions{}); err != nil {
			t.Errorf("itest: unpause kafka: %v", err)
			return
		}
		paused = false
	}
	// Registered after Terminate, so it runs before it: a paused container
	// is resumed first.
	t.Cleanup(unpause)

	bs, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("itest: kafka brokers: %v", err)
	}
	return strings.Join(bs, ","), pause, unpause
}
