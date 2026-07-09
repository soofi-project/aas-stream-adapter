//go:build integration

package nats

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// TestConsumer_Integration verifies that the NATS consumer reads
// IDTAEventPayload messages from a JetStream subject and emits them as
// StreamItems with the correct checkpoint (stream sequence).
func TestConsumer_Integration(t *testing.T) {
	ctx := context.Background()
	url := itest.StartNATS(ctx, t)
	subject := "aas-events-in-test"
	streamName := DefaultStreamName(subject)

	// 1. Connect, create stream, and publish a known message.
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream new: %v", err)
	}

	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     streamName,
		Subjects: []string{subject},
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}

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

	ack, err := js.Publish(ctx, subject, data)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	t.Logf("published at sequence %d", ack.Sequence)

	// 2. Create consumer and start from sequence 1.
	consumer, err := New(Config{URL: url, Subject: subject})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer consumer.Close()

	from := make(mirror.Checkpoint, 8)
	binary.BigEndian.PutUint64(from, 1)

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
		// Checkpoint should be the stream sequence.
		if len(item.Checkpoint) != 8 {
			t.Fatalf("checkpoint length = %d, want 8", len(item.Checkpoint))
		}
		gotSeq := binary.BigEndian.Uint64(item.Checkpoint)
		if gotSeq != uint64(ack.Sequence) {
			t.Errorf("checkpoint sequence = %d, want %d", gotSeq, ack.Sequence)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}
