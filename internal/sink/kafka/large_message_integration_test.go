//go:build integration

package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

func bigAASEvent(size int) *event.AasEvent {
	aas := aastypes.NewAssetAdministrationShell("urn:aas:big:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance))
	aas.SetDescription([]aastypes.ILangStringTextType{
		aastypes.NewLangStringTextType("en", strings.Repeat("x", size)),
	})
	return &event.AasEvent{Type: event.AasCreated, AAS: aas, Timestamp: time.Now().UTC()}
}

// A producer limit from SINK_KAFKA_MAX_MESSAGE_BYTES lets a ~4 MB event through
// a broker raised to 10 MiB; the same event with a 1 MiB producer limit fails
// with the typed error, before reaching the broker.
func TestPublisher_Integration_LargeMessage(t *testing.T) {
	ctx := context.Background()
	brokers := itest.StartKafkaWithMaxMessageBytes(ctx, t, 10<<20)
	sem := event.ChangeTypeSemantics{
		Created: event.IRIChangeTypeCreated,
		Updated: event.IRIChangeTypeUpdated,
		Deleted: event.IRIChangeTypeDeleted,
	}

	t.Run("producer limit from the setting accepts ~4 MB", func(t *testing.T) {
		t.Setenv("SINK_KAFKA_MAX_MESSAGE_BYTES", "10485760")
		limit, err := LoadMaxMessageBytes()
		if err != nil {
			t.Fatal(err)
		}
		const topic = "large-ok"
		itest.CreateTopic(t, brokers, topic, 1)
		p, err := New(Config{URL: brokers, Topic: topic, Semantics: sem, MaxMessageBytes: limit})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		if err := p.Publish(ctx, bigAASEvent(4<<20), event.Envelope{}); err != nil {
			t.Fatalf("Publish: %v", err)
		}

		r := kafkago.NewReader(kafkago.ReaderConfig{
			Brokers: []string{brokers}, Topic: topic, Partition: 0, MaxBytes: 10 << 20,
		})
		defer r.Close()
		rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		msg, err := r.ReadMessage(rctx)
		if err != nil {
			t.Fatalf("read back: %v", err)
		}
		if len(msg.Value) < 4<<20 {
			t.Errorf("read %d bytes, want >= 4 MiB", len(msg.Value))
		}
	})

	// The default producer limit (10 MiB) lets the event reach a broker still at
	// its ~1 MB default, which rejects it: that must surface as the typed error
	// at once, not be retried until the publish timeout.
	t.Run("broker at its default limit rejects with ErrEventTooLarge", func(t *testing.T) {
		defaultBroker := itest.StartKafka(ctx, t)
		const topic = "large-broker-rejects"
		itest.CreateTopic(t, defaultBroker, topic, 1)
		p, err := New(Config{URL: defaultBroker, Topic: topic, Semantics: sem})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		start := time.Now()
		err = p.Publish(ctx, bigAASEvent(4<<20), event.Envelope{})
		if !errors.Is(err, mirror.ErrEventTooLarge) {
			t.Fatalf("Publish error = %v, want ErrEventTooLarge", err)
		}
		if d := time.Since(start); d > 10*time.Second {
			t.Errorf("rejection took %s, want it not retried", d)
		}
	})

	t.Run("1 MiB producer limit fails with ErrEventTooLarge", func(t *testing.T) {
		const topic = "large-rejected"
		itest.CreateTopic(t, brokers, topic, 1)
		p, err := New(Config{URL: brokers, Topic: topic, Semantics: sem, MaxMessageBytes: 1 << 20})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer p.Close()

		err = p.Publish(ctx, bigAASEvent(4<<20), event.Envelope{})
		var tl *mirror.EventTooLargeError
		if !errors.Is(err, mirror.ErrEventTooLarge) || !errors.As(err, &tl) {
			t.Fatalf("Publish error = %v, want mirror.EventTooLargeError", err)
		}
		if tl.Limit != 1<<20 {
			t.Errorf("reported limit = %d, want 1048576", tl.Limit)
		}
	})
}
