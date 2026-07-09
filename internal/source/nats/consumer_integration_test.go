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
		// The checkpoint marks the position AFTER the event (mirror.StreamItem
		// contract): resuming at it must not replay the event itself.
		gotSeq := binary.BigEndian.Uint64(item.Checkpoint)
		if gotSeq != uint64(ack.Sequence)+1 {
			t.Errorf("checkpoint sequence = %d, want %d (sequence after the event)", gotSeq, ack.Sequence+1)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for message")
	}

	// The consumer must ack delivered messages: with AckExplicitPolicy an
	// unacked message is redelivered after AckWait forever. Poll the consumer
	// info until nothing is pending an ack.
	deadline := time.Now().Add(10 * time.Second)
	for {
		info, err := js.Consumer(ctx, streamName, consumerName(subject))
		if err != nil {
			t.Fatalf("lookup consumer: %v", err)
		}
		ci, err := info.Info(ctx)
		if err != nil {
			t.Fatalf("consumer info: %v", err)
		}
		if ci.NumAckPending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("message never acked: %d still ack-pending (would be redelivered forever)", ci.NumAckPending)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestConsumer_Integration_ResumeDoesNotReplay verifies the resume contract:
// starting from a stored checkpoint must deliver only messages after the
// checkpointed event, never the checkpointed event again.
func TestConsumer_Integration_ResumeDoesNotReplay(t *testing.T) {
	ctx := context.Background()
	url := itest.StartNATS(ctx, t)
	subject := "aas-events-in-resume-test"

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
		Name:     DefaultStreamName(subject),
		Subjects: []string{subject},
	})
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}

	publish := func(id string) {
		t.Helper()
		data, err := json.Marshal(event.IDTAEventPayload{
			SourceSemanticID:    event.IRIChangeTypeCreated,
			ObservableReference: map[string]any{"type": "ModelReference", "keys": []any{map[string]any{"type": "Submodel", "value": id}}},
			Timestamp:           time.Now().UTC(),
			Payload:             map[string]any{"id": id},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.Publish(ctx, subject, data); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	receive := func(items <-chan mirror.StreamItem) (string, mirror.Checkpoint) {
		t.Helper()
		select {
		case item := <-items:
			ing := item.Event.(*event.IngestedEvent)
			return ing.Payload.Payload.(map[string]any)["id"].(string), item.Checkpoint
		case <-time.After(15 * time.Second):
			t.Fatal("timeout waiting for message")
			return "", nil
		}
	}

	// First run: consume event 1, keep its checkpoint (simulated store).
	publish("urn:test:1")
	consumer1, err := New(Config{URL: url, Subject: subject})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	from := make(mirror.Checkpoint, 8)
	binary.BigEndian.PutUint64(from, 1)
	ctx1, cancel1 := context.WithCancel(ctx)
	items1, err := consumer1.Start(ctx1, from)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	id, cp := receive(items1)
	if id != "urn:test:1" {
		t.Fatalf("first run got %q, want urn:test:1", id)
	}
	cancel1()
	consumer1.Close()

	// Second run: resume at the stored checkpoint; only event 2 may arrive.
	publish("urn:test:2")
	consumer2, err := New(Config{URL: url, Subject: subject})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer consumer2.Close()
	items2, err := consumer2.Start(ctx, cp)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if id, _ := receive(items2); id != "urn:test:2" {
		t.Fatalf("resume replayed %q, want urn:test:2 (checkpointed event must not be redelivered)", id)
	}
}
