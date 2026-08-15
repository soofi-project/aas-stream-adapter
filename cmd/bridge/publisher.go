package main

import (
	"context"
	"log/slog"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// destinationProvisioner is the optional interface a Publisher implements when
// a routed destination needs backing storage before the first publish to it —
// the NATS publisher's EnsureSubjectStream (JetStream only acknowledges
// publishes on subjects an existing stream matches). Kafka and MQTT need no
// per-destination provisioning (broker auto-create / plain topics).
type destinationProvisioner interface {
	EnsureSubjectStream(ctx context.Context, subject string) error
}

// provisioningPublisher decorates a TopicPublisher so each routed destination
// is provisioned once (memoized) before the first PublishTo on it. Routed
// destinations are dynamic — they come from BasicEventElement messageTopics in
// the model, not from configuration — so startup-time provisioning cannot know
// them all.
type provisioningPublisher struct {
	mirror.Publisher
	topics mirror.TopicPublisher
	prov   destinationProvisioner
	log    *slog.Logger

	// provisioned memoizes destinations whose EnsureSubjectStream succeeded.
	provisioned sync.Map
}

// wrapPublisher returns pub decorated with per-destination provisioning when
// pub supports both per-message topics and destination provisioning; otherwise
// pub is returned unchanged.
func wrapPublisher(pub mirror.Publisher, logger *slog.Logger) mirror.Publisher {
	tp, ok := pub.(mirror.TopicPublisher)
	if !ok {
		return pub
	}
	prov, ok := pub.(destinationProvisioner)
	if !ok {
		return pub
	}
	return &provisioningPublisher{Publisher: pub, topics: tp, prov: prov, log: logger}
}

// PublishTo implements mirror.TopicPublisher: it ensures the destination
// exists (once per topic), then delegates. A provisioning failure is only a
// warning — the publish itself decides whether the destination is usable, and
// its error is the one that stops the pipeline.
func (p *provisioningPublisher) PublishTo(ctx context.Context, topic string, ev event.Event, commitID string) error {
	// Check-then-act is fine here: mirror.Run publishes from a single
	// goroutine, and EnsureSubjectStream is idempotent anyway.
	if _, done := p.provisioned.Load(topic); !done {
		if err := p.prov.EnsureSubjectStream(ctx, topic); err != nil {
			p.log.Warn("could not provision routed destination; publish may fail", "topic", topic, "error", err)
		} else {
			p.provisioned.Store(topic, struct{}{})
		}
	}
	return p.topics.PublishTo(ctx, topic, ev, commitID)
}

// Compile-time assertion that the decorator satisfies mirror.TopicPublisher.
var _ mirror.TopicPublisher = (*provisioningPublisher)(nil)
