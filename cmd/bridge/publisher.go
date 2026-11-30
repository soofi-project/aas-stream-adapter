package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// bridgePublishers is what the bridge publishes through: the publisher the
// pipelines share, the routers' KnownBroker (nil with a single sink), and the
// startup provisioning and shutdown of every underlying sink.
type bridgePublishers struct {
	pipeline    mirror.Publisher
	knownBroker func(brokerKey string) bool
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
			pipeline:  wrap(raw),
			provision: func(ctx context.Context) { wiring.ProvisionPublisher(ctx, raw, logger) },
			close:     func() { raw.Close() },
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
		provision: func(ctx context.Context) {
			set.EachRaw(func(name string, raw mirror.Publisher) {
				wiring.ProvisionPublisher(ctx, raw, logger.With("sink", name))
			})
		},
		close: func() { set.Close() },
	}, nil
}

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
func (p *provisioningPublisher) PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	// Check-then-act races between the bridge's three pipelines, which
	// share this decorator; the race is harmless because sync.Map keeps the
	// memo consistent and EnsureSubjectStream is idempotent.
	if _, done := p.provisioned.Load(topic); !done {
		if err := p.prov.EnsureSubjectStream(ctx, topic); err != nil {
			p.log.Warn("could not provision routed destination; publish may fail", "topic", topic, "error", err)
		} else {
			p.provisioned.Store(topic, struct{}{})
		}
	}
	return p.topics.PublishTo(ctx, topic, ev, env)
}

// Compile-time assertion that the decorator satisfies mirror.TopicPublisher.
var _ mirror.TopicPublisher = (*provisioningPublisher)(nil)
