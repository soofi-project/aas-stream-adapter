package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/kafka"
	natssink "github.com/soofi-project/aas-stream-adapter/internal/sink/nats"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// bridgePublishers is what the bridge publishes through: the publisher the
// pipelines share, the routers' KnownBroker (nil with a single sink) and
// ValidTopic, and the startup provisioning and shutdown of every underlying
// sink.
type bridgePublishers struct {
	pipeline    mirror.Publisher
	knownBroker func(brokerKey string) bool
	validTopic  func(brokerKey, topic string) error
	provision   func(ctx context.Context)
	close       func()
}

// buildPublishers connects the sinks. Without SINKS_FILE it is the one
// SINK_* publisher, exactly as before sink maps. With SINKS_FILE it is a
// wiring.SinkSet, a publisher per sink that mirror.Run selects per event by
// the messageBroker reference; one log line per sink records its name, type,
// default topic, number of references and whether it is the default, never
// its URL, which may carry credentials.
//
// Each sink is decorated with wrapPublisher: routed destinations
// (BasicEventElement messageTopics) are dynamic, so per-destination
// provisioning happens lazily on first publish rather than at startup. The
// startup provisioning runs on the undecorated sinks, whose optional
// provisioning interfaces the decorator hides. A nil logger falls back to
// slog.Default().
func buildPublishers(cfg *config.Config, logger *slog.Logger) (*bridgePublishers, error) {
	if logger == nil {
		logger = slog.Default()
	}
	wrap := func(p mirror.Publisher) mirror.Publisher { return wrapPublisher(p, logger) }
	if cfg.Sinks == nil {
		raw, err := wiring.NewPublisher(cfg.Sink, cfg.Encoding, logger)
		if err != nil {
			return nil, fmt.Errorf("build publisher: %w", err)
		}
		return &bridgePublishers{
			pipeline:   wrap(raw),
			validTopic: func(_, topic string) error { return wiring.ValidTopicOn(raw, topic) },
			provision:  func(ctx context.Context) { wiring.ProvisionPublisher(ctx, raw, logger) },
			close:      func() { raw.Close() },
		}, nil
	}

	set, err := wiring.NewSinkSet(cfg.Sinks, cfg.Encoding, logger, wrap)
	if err != nil {
		return nil, fmt.Errorf("build sinks from SINKS_FILE %s: %w", cfg.Sinks.Path, err)
	}
	for _, e := range cfg.Sinks.Sinks {
		logger.Info("sink configured",
			"name", e.Name,
			"type", string(e.Sink.Type),
			"topic", e.Sink.Topic,
			"references", len(e.References),
			"default", e.Name == cfg.Sinks.Default,
		)
	}
	return &bridgePublishers{
		pipeline:    set,
		knownBroker: set.Known,
		validTopic:  set.ValidTopic,
		provision: func(ctx context.Context) {
			set.EachRaw(func(name string, raw mirror.Publisher) {
				wiring.ProvisionPublisher(ctx, raw, logger.With("sink", name))
			})
		},
		close: func() { set.Close() },
	}, nil
}

// subjectStreamProvisioner is the NATS publisher's per-destination hook:
// JetStream only acknowledges publishes on subjects an existing stream
// matches, so EnsureSubjectStream creates that stream.
type subjectStreamProvisioner interface {
	EnsureSubjectStream(ctx context.Context, subject string) error
}

// routedTopicProvisioner is the Kafka publisher's per-destination hook: the
// first produce to a topic that does not exist yet fails with "Unknown Topic
// Or Partition" and is not retried, so EnsureRoutedTopic creates the topic and
// waits for its leader (#266). MQTT needs no per-destination provisioning.
type routedTopicProvisioner interface {
	EnsureRoutedTopic(ctx context.Context, topic string) error
}

// Compile-time assertions: the decorator wraps the real sinks only while
// these methods keep their signatures. wrapPublisher otherwise falls back to
// the bare publisher without a word.
var (
	_ subjectStreamProvisioner = (*natssink.Publisher)(nil)
	_ routedTopicProvisioner   = (*kafka.Publisher)(nil)
)

// provisioningPublisher decorates a TopicPublisher so each routed destination
// is provisioned once (memoized) before the first PublishTo on it. Routed
// destinations are dynamic — they come from BasicEventElement messageTopics in
// the model, not from configuration — so startup-time provisioning cannot know
// them all.
type provisioningPublisher struct {
	mirror.Publisher
	topics mirror.TopicPublisher
	ensure func(ctx context.Context, dest string) error
	log    *slog.Logger

	// provisioned memoizes destinations whose ensure succeeded.
	provisioned sync.Map
	// rejected memoizes destinations the broker refused (mirror.ErrTopicRejected)
	// until the bridge restarts.
	rejected sync.Map
}

// wrapPublisher returns pub decorated with per-destination provisioning when
// pub supports per-message topics and one of the provisioning hooks; otherwise
// pub is returned unchanged.
func wrapPublisher(pub mirror.Publisher, logger *slog.Logger) mirror.Publisher {
	tp, ok := pub.(mirror.TopicPublisher)
	if !ok {
		return pub
	}
	var ensure func(ctx context.Context, dest string) error
	switch prov := pub.(type) {
	case subjectStreamProvisioner:
		ensure = prov.EnsureSubjectStream
	case routedTopicProvisioner:
		ensure = prov.EnsureRoutedTopic
	default:
		return pub
	}
	return &provisioningPublisher{Publisher: pub, topics: tp, ensure: ensure, log: logger}
}

// PublishTo implements mirror.TopicPublisher: it ensures the destination
// exists (once per topic), then delegates. A provisioning failure is only a
// warning — the publish itself decides whether the destination is usable, and
// its error is the one that stops the pipeline. The exception is a destination
// the broker refuses for good (mirror.ErrTopicRejected): its events are
// skipped with one warning, and each later one at debug level, as the router
// skips a topic ValidateTopic rejects, so one BasicEventElement does not stop
// the pipeline for all others. The rejection holds until the bridge restarts,
// so removing the colliding topic takes a restart to take effect.
func (p *provisioningPublisher) PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	if _, bad := p.rejected.Load(topic); bad {
		p.log.Debug("skipping event for routed destination its broker refuses", "topic", topic)
		return nil
	}
	// Check-then-act races between the bridge's three pipelines, which
	// share this decorator; the race is harmless because sync.Map keeps the
	// memo consistent and both hooks are idempotent.
	if _, done := p.provisioned.Load(topic); !done {
		if err := p.ensure(ctx, topic); errors.Is(err, mirror.ErrTopicRejected) {
			if _, warned := p.rejected.LoadOrStore(topic, struct{}{}); !warned {
				p.log.Warn("skipping routed destination its broker refuses", "topic", topic, "error", err)
			}
			return nil
		} else if err != nil {
			p.log.Warn("could not provision routed destination; publish may fail", "topic", topic, "error", err)
		} else {
			p.provisioned.Store(topic, struct{}{})
		}
	}
	return p.topics.PublishTo(ctx, topic, ev, env)
}

// Compile-time assertion that the decorator satisfies mirror.TopicPublisher.
var _ mirror.TopicPublisher = (*provisioningPublisher)(nil)
