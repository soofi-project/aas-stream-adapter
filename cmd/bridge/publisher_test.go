package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// fakeTopicPublisher records publishes and per-destination provisioning calls.
type fakeTopicPublisher struct {
	ensured   []string
	ensureErr error
	published []string
}

func (f *fakeTopicPublisher) Name() string                                               { return "fake" }
func (f *fakeTopicPublisher) Publish(context.Context, event.Event, event.Envelope) error { return nil }
func (f *fakeTopicPublisher) Close() error                                               { return nil }
func (f *fakeTopicPublisher) PublishTo(_ context.Context, topic string, _ event.Event, _ event.Envelope) error {
	f.published = append(f.published, topic)
	return nil
}
func (f *fakeTopicPublisher) EnsureSubjectStream(_ context.Context, subject string) error {
	f.ensured = append(f.ensured, subject)
	return f.ensureErr
}

// plainPublisher supports neither per-message topics nor provisioning.
type plainPublisher struct{}

func (plainPublisher) Name() string                                               { return "plain" }
func (plainPublisher) Publish(context.Context, event.Event, event.Envelope) error { return nil }
func (plainPublisher) Close() error                                               { return nil }

// A publisher without the provisioning hook must pass through unwrapped so
// mirror.Run sees its original TopicPublisher capability (or lack thereof).
func TestWrapPublisherPassesThroughUnsupported(t *testing.T) {
	p := plainPublisher{}
	if got := wrapPublisher(p, slog.Default()); got != mirror.Publisher(p) {
		t.Errorf("wrapPublisher(plain) = %T, want the publisher unchanged", got)
	}
}

// Each routed destination is provisioned exactly once, before the publish.
func TestProvisioningPublisherEnsuresOncePerTopic(t *testing.T) {
	f := &fakeTopicPublisher{}
	wrapped := wrapPublisher(f, slog.Default()).(mirror.TopicPublisher)

	for _, topic := range []string{"a", "b", "a", "a"} {
		if err := wrapped.PublishTo(context.Background(), topic, nil, event.Envelope{}); err != nil {
			t.Fatalf("PublishTo(%q): %v", topic, err)
		}
	}
	if len(f.published) != 4 {
		t.Errorf("published %d messages, want 4", len(f.published))
	}
	if len(f.ensured) != 2 || f.ensured[0] != "a" || f.ensured[1] != "b" {
		t.Errorf("ensured = %v, want [a b] (once per distinct topic)", f.ensured)
	}
}

// A provisioning failure must not block the publish (the publish error is the
// authoritative one) and must not be memoized, so it is retried next time.
func TestProvisioningPublisherRetriesFailedProvisioning(t *testing.T) {
	f := &fakeTopicPublisher{ensureErr: errors.New("boom")}
	wrapped := wrapPublisher(f, slog.Default()).(mirror.TopicPublisher)

	for range 2 {
		if err := wrapped.PublishTo(context.Background(), "a", nil, event.Envelope{}); err != nil {
			t.Fatalf("PublishTo: %v", err)
		}
	}
	if len(f.published) != 2 {
		t.Errorf("published %d messages, want 2 (provisioning failure must not block)", len(f.published))
	}
	if len(f.ensured) != 2 {
		t.Errorf("ensure called %d times, want 2 (failure not memoized)", len(f.ensured))
	}
}

// fakeKafkaTopicPublisher records publishes and calls of the Kafka sink's
// provisioning hook, EnsureRoutedTopic (#266). It has no EnsureSubjectStream.
type fakeKafkaTopicPublisher struct {
	ensured   []string
	ensureErr error
	published []string
}

func (f *fakeKafkaTopicPublisher) Name() string { return "fake-kafka" }
func (f *fakeKafkaTopicPublisher) Publish(context.Context, event.Event, event.Envelope) error {
	return nil
}
func (f *fakeKafkaTopicPublisher) Close() error { return nil }
func (f *fakeKafkaTopicPublisher) PublishTo(_ context.Context, topic string, _ event.Event, _ event.Envelope) error {
	f.published = append(f.published, topic)
	return nil
}
func (f *fakeKafkaTopicPublisher) EnsureRoutedTopic(_ context.Context, topic string) error {
	f.ensured = append(f.ensured, topic)
	return f.ensureErr
}

// A Kafka-style publisher gets the decorator too, and each routed topic is
// created exactly once, before its first publish.
func TestProvisioningPublisherEnsuresKafkaTopicOncePerTopic(t *testing.T) {
	f := &fakeKafkaTopicPublisher{}
	wrapped, ok := wrapPublisher(f, slog.Default()).(*provisioningPublisher)
	if !ok {
		t.Fatal("wrapPublisher did not decorate a publisher with EnsureRoutedTopic")
	}

	for _, topic := range []string{"a", "b", "a", "a"} {
		if err := wrapped.PublishTo(context.Background(), topic, nil, event.Envelope{}); err != nil {
			t.Fatalf("PublishTo(%q): %v", topic, err)
		}
	}
	if len(f.published) != 4 {
		t.Errorf("published %d messages, want 4", len(f.published))
	}
	if len(f.ensured) != 2 || f.ensured[0] != "a" || f.ensured[1] != "b" {
		t.Errorf("ensured = %v, want [a b] (once per distinct topic)", f.ensured)
	}
}

// A failed topic creation does not block the publish (the broker's
// auto-create stays the fallback) and is retried on the next publish.
func TestProvisioningPublisherRetriesFailedKafkaTopic(t *testing.T) {
	f := &fakeKafkaTopicPublisher{ensureErr: errors.New("not authorized")}
	wrapped := wrapPublisher(f, slog.Default()).(mirror.TopicPublisher)

	for range 2 {
		if err := wrapped.PublishTo(context.Background(), "a", nil, event.Envelope{}); err != nil {
			t.Fatalf("PublishTo: %v", err)
		}
	}
	if len(f.published) != 2 {
		t.Errorf("published %d messages, want 2 (provisioning failure must not block)", len(f.published))
	}
	if len(f.ensured) != 2 {
		t.Errorf("ensure called %d times, want 2 (failure not memoized)", len(f.ensured))
	}
}

// A destination the broker refuses for good (a Kafka topic colliding with an
// existing one) is skipped with one warning instead of being published, so the
// publish cannot stop the pipeline; other destinations keep flowing.
func TestProvisioningPublisherSkipsRejectedTopic(t *testing.T) {
	f := &fakeKafkaTopicPublisher{}
	wrapped := wrapPublisher(f, slog.Default()).(mirror.TopicPublisher)
	reject := fmt.Errorf("create routed topic: %w: collides", mirror.ErrTopicRejected)

	f.ensureErr = reject
	for range 3 {
		if err := wrapped.PublishTo(context.Background(), "plant_line1", nil, event.Envelope{}); err != nil {
			t.Fatalf("PublishTo(rejected): %v, want nil (skipped)", err)
		}
	}
	f.ensureErr = nil
	if err := wrapped.PublishTo(context.Background(), "plant.line1", nil, event.Envelope{}); err != nil {
		t.Fatalf("PublishTo(good): %v", err)
	}
	if len(f.published) != 1 || f.published[0] != "plant.line1" {
		t.Errorf("published = %v, want only [plant.line1]", f.published)
	}
	if len(f.ensured) != 2 {
		t.Errorf("ensure called %d times, want 2 (a rejection is memoized)", len(f.ensured))
	}
}
