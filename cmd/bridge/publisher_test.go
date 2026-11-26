package main

import (
	"context"
	"errors"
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
