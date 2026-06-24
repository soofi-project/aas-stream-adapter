//go:build integration

package itest

import (
	"context"
	"strings"
	"testing"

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
