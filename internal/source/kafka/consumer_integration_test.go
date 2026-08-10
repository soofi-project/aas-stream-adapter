//go:build integration

package kafka

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestConsumer_Integration verifies that the Kafka consumer reads
// IDTAEventPayload messages from a topic and emits them as StreamItems with
// the correct checkpoint (offset+1).
func TestConsumer_Integration(t *testing.T) {
	ctx := context.Background()
	brokers := itest.StartKafka(ctx, t)
	topic := "aas-events-in-test"
	itest.CreateTopic(t, brokers, topic, 1)

	// 1. Publish a known IDTAEventPayload message via raw kafka-go writer.
	payload := event.IDTAEventPayload{
		SourceSemanticID:    event.IRIChangeTypeCreated,
		ObservableReference: map[string]any{"type": "ModelReference", "keys": []any{map[string]any{"type": "Submodel", "value": "urn:test:1"}}},
		Timestamp:           time.Now().UTC(),
		Payload:             map[string]any{"id": "urn:test:1"},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}

	w := &kafkago.Writer{
		Addr:     kafkago.TCP(splitBrokers(brokers)...),
		Topic:    topic,
		Balancer: &kafkago.Hash{},
	}
	itest.Eventually(t, 15*time.Second, func() error {
		return w.WriteMessages(ctx, kafkago.Message{Key: []byte("key-1"), Value: data})
	})
	w.Close()

	// 2. Create the consumer and read from offset 0.
	consumer, err := New(Config{URL: brokers, Topic: topic})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer consumer.Close()

	from := make(mirror.Checkpoint, 8)
	binary.BigEndian.PutUint64(from, 0)

	items, err := consumer.Start(ctx, from)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	select {
	case item := <-items:
		ingested, ok := item.Event.(*event.IngestedEvent)
		if !ok {
			t.Fatalf("expected *event.IngestedEvent, got %T", item.Event)
		}
		if ingested.Payload.SourceSemanticID != event.IRIChangeTypeCreated {
			t.Errorf("SourceSemanticID = %q, want %q", ingested.Payload.SourceSemanticID, event.IRIChangeTypeCreated)
		}
		// Checkpoint should be offset+1 = 1
		if len(item.Checkpoint) != 8 {
			t.Fatalf("checkpoint length = %d, want 8", len(item.Checkpoint))
		}
		gotCP := binary.BigEndian.Uint64(item.Checkpoint)
		if gotCP != 1 {
			t.Errorf("checkpoint = %d, want 1", gotCP)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}
