//go:build integration

package itest

import (
	"context"
	"strconv"
	"strings"
	"testing"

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
