package wiring

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// SinkSet is the sink map of cmd/bridge (SINKS_FILE) as one publisher: a
// connected publisher per configured sink, selected per event by the
// messageBroker reference key of the subscribing BasicEventElement
// (mirror.SinkSelector). The empty key and a key no sink lists select the
// default sink.
//
// Everything is built by the constructor and only read afterwards, so one
// SinkSet is safe to share between the bridge's pipelines.
type SinkSet struct {
	cfg   *config.SinksConfig
	sinks map[string]sinkPair
	order []string // sink names in file order
	def   string
}

// sinkPair holds a sink's publisher as built (raw, for provisioning, whose
// optional interfaces a decorator hides) and as the pipeline uses it (pub).
type sinkPair struct{ raw, pub mirror.Publisher }

// NewSinkSet connects one publisher per sink of sc, each with the global
// encoding, and decorates it with wrap (nil keeps it as built). If a sink
// cannot be built, the ones already built are closed and the error names the
// sink.
func NewSinkSet(sc *config.SinksConfig, enc config.Encoding, logger *slog.Logger, wrap func(mirror.Publisher) mirror.Publisher) (*SinkSet, error) {
	if logger == nil {
		logger = slog.Default()
	}
	return newSinkSet(sc, func(e config.SinkEntry) (mirror.Publisher, error) {
		return NewNamedPublisher(e.Name, e.Sink, enc, logger.With("sink", e.Name))
	}, wrap)
}

// newSinkSet is NewSinkSet with the publisher construction injected.
func newSinkSet(sc *config.SinksConfig, build func(config.SinkEntry) (mirror.Publisher, error), wrap func(mirror.Publisher) mirror.Publisher) (*SinkSet, error) {
	s := &SinkSet{cfg: sc, sinks: make(map[string]sinkPair, len(sc.Sinks)), def: sc.Default}
	// Checked before anything connects; LoadSinksFile already guarantees it,
	// a hand-built SinksConfig might not.
	if sc.DefaultEntry().Name == "" {
		return nil, fmt.Errorf("default sink %q is not in the sink map", sc.Default)
	}
	for _, e := range sc.Sinks {
		raw, err := build(e)
		if err != nil {
			closeErr := s.Close()
			return nil, errors.Join(fmt.Errorf("build sink %s: %w", e.Name, err), closeErr)
		}
		pub := raw
		if wrap != nil {
			pub = wrap(raw)
		}
		s.sinks[e.Name] = sinkPair{raw: raw, pub: pub}
		s.order = append(s.order, e.Name)
	}
	return s, nil
}

// Select implements mirror.SinkSelector.
func (s *SinkSet) Select(brokerRef string) (string, mirror.Publisher) {
	if e, ok := s.cfg.Lookup(brokerRef); ok {
		return e.Name, s.sinks[e.Name].pub
	}
	return s.def, s.sinks[s.def].pub
}

// Known reports whether a sink lists the messageBroker reference key, for
// the routers' KnownBroker: an unknown non-empty key goes to the default sink
// and is warned about once.
func (s *SinkSet) Known(brokerRef string) bool {
	_, ok := s.cfg.Lookup(brokerRef)
	return ok
}

// ValidTopic reports why the sink brokerRef selects cannot publish on topic,
// or nil when it can, for the routers' ValidTopic. It selects the sink as
// Select does (a listed reference's sink, else the default) and checks the
// publisher as built, before decoration (ValidTopicOn).
func (s *SinkSet) ValidTopic(brokerRef, topic string) error {
	name := s.def
	if e, ok := s.cfg.Lookup(brokerRef); ok {
		name = e.Name
	}
	return ValidTopicOn(s.sinks[name].raw, topic)
}

// ValidTopicOn reports why pub cannot publish on topic, or nil when it can.
// A sink without per-message topics (not a mirror.TopicPublisher, such as
// HTTP) publishes every event on its own endpoint and ignores the topic, so
// any topic is fine for it. A sink that is a mirror.TopicValidator decides
// itself; any other is not checked.
func ValidTopicOn(pub mirror.Publisher, topic string) error {
	if _, ok := pub.(mirror.TopicPublisher); !ok {
		return nil
	}
	if v, ok := pub.(mirror.TopicValidator); ok {
		return v.ValidateTopic(topic)
	}
	return nil
}

// Name lists the sinks in file order, the default marked with '*'. It is for
// logs only.
func (s *SinkSet) Name() string {
	names := make([]string, len(s.order))
	for i, n := range s.order {
		if n == s.def {
			n += "*"
		}
		names[i] = n
	}
	return "sinks:" + strings.Join(names, ",")
}

// Publish publishes on the default sink. mirror.Run does not call it: it
// publishes on the sink Select returns.
func (s *SinkSet) Publish(ctx context.Context, ev event.Event, env event.Envelope) error {
	return s.sinks[s.def].pub.Publish(ctx, ev, env)
}

// PublishTo publishes on the default sink, to topic when the default sink
// supports per-message topics. mirror.Run does not call it.
func (s *SinkSet) PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error {
	def := s.sinks[s.def].pub
	if tp, ok := def.(mirror.TopicPublisher); ok {
		return tp.PublishTo(ctx, topic, ev, env)
	}
	return def.Publish(ctx, ev, env)
}

// Close closes every sink and returns all their errors.
func (s *SinkSet) Close() error {
	var errs []error
	for _, n := range s.order {
		if err := s.sinks[n].raw.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close sink %s: %w", n, err))
		}
	}
	return errors.Join(errs...)
}

// EachRaw calls fn for every sink in file order with the publisher as built,
// before decoration, so provisioning sees its optional interfaces.
func (s *SinkSet) EachRaw(fn func(name string, raw mirror.Publisher)) {
	for _, n := range s.order {
		fn(n, s.sinks[n].raw)
	}
}

var (
	_ mirror.SinkSelector   = (*SinkSet)(nil)
	_ mirror.TopicPublisher = (*SinkSet)(nil)
)
