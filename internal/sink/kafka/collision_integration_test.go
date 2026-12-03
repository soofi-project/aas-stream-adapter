//go:build integration

package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Kafka equates '.' and '_' in topic names and refuses a topic that collides
// with an existing one. ValidateTopic cannot see that, so EnsureRoutedTopic
// reports it as mirror.ErrTopicRejected, which the bridge skips.
func TestEnsureRoutedTopic_Integration_CollisionIsRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	brokers := itest.StartKafka(ctx, t)
	p, err := New(Config{URL: brokers, Topic: "events", Semantics: event.ChangeTypeSemantics{
		Created: event.IRIChangeTypeCreated, Updated: event.IRIChangeTypeUpdated, Deleted: event.IRIChangeTypeDeleted,
	}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	if err := p.EnsureRoutedTopic(ctx, "plant.line1"); err != nil {
		t.Fatalf("EnsureRoutedTopic(plant.line1): %v", err)
	}
	if err := p.ValidateTopic("plant_line1"); err != nil {
		t.Fatalf("ValidateTopic(plant_line1) = %v, want nil: the name alone is valid", err)
	}
	err = p.EnsureRoutedTopic(ctx, "plant_line1")
	if !errors.Is(err, mirror.ErrTopicRejected) {
		t.Fatalf("EnsureRoutedTopic(plant_line1) = %v, want mirror.ErrTopicRejected", err)
	}
	if err := p.PublishTo(ctx, "plant.line1", sampleEvent(), event.Envelope{}); err != nil {
		t.Errorf("PublishTo(plant.line1) after the collision: %v", err)
	}
}
