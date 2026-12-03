//go:build integration

package kafka

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// EnsureTopic creates a missing event topic with one partition, leaves an
// existing one as it is and warns when that one has more partitions, since
// order across observables holds only on a single partition. Both creates go
// through kafka-go's Client, whose CreateTopics version accepts -1 for the
// broker's default replication factor.
func TestEnsureTopic_Integration_PartitionsAndReplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	brokers := itest.StartKafka(ctx, t)
	client := &kafkago.Client{Addr: kafkago.TCP(splitBrokers(brokers)...)}

	partitions := func(t *testing.T, topic string) int {
		t.Helper()
		res, err := client.Metadata(ctx, &kafkago.MetadataRequest{Topics: []string{topic}})
		if err != nil {
			t.Fatalf("Metadata: %v", err)
		}
		return len(res.Topics[0].Partitions)
	}
	ensure := func(t *testing.T, topic string) string {
		t.Helper()
		var logs bytes.Buffer
		p, err := New(Config{URL: brokers, Topic: topic, Logger: slog.New(slog.NewTextHandler(&logs, nil)),
			Semantics: event.ChangeTypeSemantics{Created: event.IRIChangeTypeCreated, Updated: event.IRIChangeTypeUpdated, Deleted: event.IRIChangeTypeDeleted}})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()
		if err := p.EnsureTopic(ctx); err != nil {
			t.Fatalf("EnsureTopic: %v", err)
		}
		return logs.String()
	}
	const warning = "more than one partition"

	t.Run("missing topic gets one partition", func(t *testing.T) {
		if logs := ensure(t, "events-new"); strings.Contains(logs, warning) {
			t.Errorf("warned for a topic it created itself:\n%s", logs)
		}
		if n := partitions(t, "events-new"); n != 1 {
			t.Errorf("partitions = %d, want 1", n)
		}
	})

	t.Run("existing partitioned topic is kept and warned about", func(t *testing.T) {
		res, err := client.CreateTopics(ctx, &kafkago.CreateTopicsRequest{Topics: []kafkago.TopicConfig{{Topic: "events-wide", NumPartitions: 3, ReplicationFactor: 1}}})
		if err != nil || res.Errors["events-wide"] != nil {
			t.Fatalf("CreateTopics: %v / %v", err, res.Errors["events-wide"])
		}
		if logs := ensure(t, "events-wide"); !strings.Contains(logs, warning) {
			t.Errorf("no partition warning; log:\n%s", logs)
		}
		if n := partitions(t, "events-wide"); n != 3 {
			t.Errorf("partitions = %d, want 3 unchanged", n)
		}
	})

	t.Run("checkpoint topic gets one partition", func(t *testing.T) {
		if err := CreateCheckpointTopic(ctx, CheckpointConfig{URL: brokers, Topic: "cp-new", Source: "s"}); err != nil {
			t.Fatalf("CreateCheckpointTopic: %v", err)
		}
		if err := CreateCheckpointTopic(ctx, CheckpointConfig{URL: brokers, Topic: "cp-new", Source: "s"}); err != nil {
			t.Fatalf("CreateCheckpointTopic again: %v", err)
		}
		if n := partitions(t, "cp-new"); n != 1 {
			t.Errorf("partitions = %d, want 1", n)
		}
	})
}
