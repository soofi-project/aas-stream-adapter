package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/eventing"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	httpsink "github.com/soofi-project/aas-stream-adapter/internal/sink/http"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/kafka"
	mqttsink "github.com/soofi-project/aas-stream-adapter/internal/sink/mqtt"
	natssink "github.com/soofi-project/aas-stream-adapter/internal/sink/nats"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
	pgAAS "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/aas"
	pgCD "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/conceptdescription"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// newSource constructs the SourceAdapter selected by the configuration.
//
// Only the MongoDB backend is wired so far (implementation priority: MongoDB
// first); PostgreSQL is accepted by config validation but rejected here until
// its adapter lands.
func newSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger) (mirror.SourceAdapter, error) {
	switch cfg.Type {
	case config.SourceMongoDB:
		return newMongoSource(ctx, cfg, logger)
	case config.SourcePostgreSQL:
		return newPostgresSource(ctx, cfg, logger)
	default:
		return nil, fmt.Errorf("unknown source backend %q", cfg.Type)
	}
}

// newMongoSource selects the MongoDB adapter for the configured AAS entity.
func newMongoSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger) (mirror.SourceAdapter, error) {
	switch cfg.Entity {
	case config.EntityAAS:
		return aas.New(ctx, aas.Config{
			URI:            cfg.URI,
			DatabaseName:   cfg.Database,
			CollectionName: cfg.Collection,
			Logger:         logger,
		})
	case config.EntitySubmodel:
		return submodel.New(ctx, submodel.Config{
			URI:            cfg.URI,
			DatabaseName:   cfg.Database,
			CollectionName: cfg.Collection,
			Logger:         logger,
		})
	case config.EntityConceptDescription:
		return conceptdescription.New(ctx, conceptdescription.Config{
			URI:            cfg.URI,
			DatabaseName:   cfg.Database,
			CollectionName: cfg.Collection,
			Logger:         logger,
		})
	default:
		return nil, fmt.Errorf("unknown source entity %q", cfg.Entity)
	}
}

// newPostgresSource selects the PostgreSQL source adapter for the configured
// AAS entity.
func newPostgresSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger) (mirror.SourceAdapter, error) {
	switch cfg.Entity {
	case config.EntityAAS:
		return pgAAS.New(ctx, pgAAS.Config{
			URI:    cfg.URI,
			Logger: logger,
		})
	case config.EntitySubmodel:
		return pgSubmodel.New(ctx, pgSubmodel.Config{
			URI:    cfg.URI,
			Logger: logger,
		})
	case config.EntityConceptDescription:
		return pgCD.New(ctx, pgCD.Config{
			URI:    cfg.URI,
			Logger: logger,
		})
	default:
		return nil, fmt.Errorf("unknown postgres source entity %q", cfg.Entity)
	}
}

// newPublisher constructs the Publisher selected by the configuration.
//
// Kafka (#22), NATS (#20) and MQTT (#21) are wired. Encoding (json/json+blob)
// is passed through so the publisher can honor PAYLOAD_ENCODING. Sink-specific
// tuning (e.g. MQTT QoS via SINK_MQTT_QOS) is loaded by the sink itself, not
// threaded through this generic seam — same pattern as Kafka's Acks.
func newPublisher(ctx context.Context, cfg config.SinkConfig, enc config.Encoding, logger *slog.Logger) (mirror.Publisher, error) {
	switch cfg.Type {
	case config.SinkKafka:
		return kafka.New(kafka.Config{
			URL:      cfg.URL,
			Topic:    cfg.Topic,
			Encoding: kafka.Encoding(enc),
			Logger:   logger,
		})
	case config.SinkNATS:
		return natssink.New(natssink.Config{
			URL:      cfg.URL,
			Subject:  cfg.Topic,
			Encoding: natssink.Encoding(enc),
			Logger:   logger,
		})
	case config.SinkMQTT:
		qos, err := mqttsink.LoadQoS()
		if err != nil {
			return nil, err
		}
		return mqttsink.New(mqttsink.Config{
			URL:      cfg.URL,
			Topic:    cfg.Topic,
			QoS:      qos,
			Encoding: mqttsink.Encoding(enc),
			Logger:   logger,
		})
	case config.SinkHTTP:
		timeout, err := httpsink.LoadTimeout()
		if err != nil {
			return nil, err
		}
		maxAttempts, err := httpsink.LoadMaxAttempts()
		if err != nil {
			return nil, err
		}
		return httpsink.New(httpsink.Config{
			URL:         cfg.URL,
			Encoding:    httpsink.Encoding(enc),
			Timeout:     timeout,
			MaxAttempts: maxAttempts,
			Logger:      logger,
		})
	default:
		return nil, fmt.Errorf("unknown sink backend %q", cfg.Type)
	}
}

// newCheckpointStore constructs the CheckpointStore selected by the
// configuration. The store lives in the sink's broker, so sink is passed for
// connection details. source is the checkpoint key (SourceAdapter.Name()) the
// store reads and writes.
func newCheckpointStore(ctx context.Context, cfg config.CheckpointConfig, sink config.SinkConfig, source string, logger *slog.Logger) (mirror.CheckpointStore, error) {
	switch cfg.Type {
	case config.SinkKafka:
		return kafka.NewCheckpointStore(kafka.CheckpointConfig{
			URL:    sink.URL,  // checkpoint store lives in the sink's broker
			Topic:  cfg.Topic, // empty -> kafka.DefaultCheckpointTopic
			Source: source,
			Logger: logger,
		})
	case config.SinkNATS:
		return natssink.NewCheckpointStore(natssink.CheckpointConfig{
			URL:    sink.URL,
			Bucket: cfg.Topic, // empty → natssink.DefaultCheckpointBucket
			Source: source,
			Logger: logger,
		})
	case config.SinkMQTT:
		return mqttsink.NewCheckpointStore(mqttsink.CheckpointConfig{
			URL:         sink.URL,
			TopicPrefix: cfg.Topic, // empty → mqttsink.DefaultCheckpointTopicPrefix
			Source:      source,
			Logger:      logger,
		})
	default:
		return nil, fmt.Errorf("unknown checkpoint backend %q", cfg.Type)
	}
}

// checkpointProvisioner is the optional interface a CheckpointStore implements
// when it can provision its own backing storage (e.g. create a compacted Kafka
// topic). run calls EnsureTopic best-effort at startup.
type checkpointProvisioner interface {
	EnsureTopic(context.Context) error
}

// publisherProvisioner is the optional interface a Publisher implements when it
// can provision its own backing topic. run calls EnsureTopic best-effort at
// startup to avoid the race where auto-creation is triggered but the first
// produce arrives before the leader is elected.
type publisherProvisioner interface {
	EnsureTopic(context.Context) error
}

// streamProvisioner is the optional interface a Publisher implements when it
// can provision its own JetStream stream at startup.
type streamProvisioner interface {
	EnsureStream(context.Context) error
}

// run is the composition root: it builds the source, publisher and checkpoint
// store from cfg, then drives the mirroring pipeline until ctx is cancelled or
// the pipeline returns. Each component is closed on return.
//
// It returns the first construction or pipeline error so main can exit non-zero
// and let the orchestrator restart the process from the last stored checkpoint.
func run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	source, err := newSource(ctx, cfg.Source, logger)
	if err != nil {
		return fmt.Errorf("build source: %w", err)
	}
	// SourceAdapter does not require Close, but the MongoDB adapters hold a
	// client connection that must be released.
	if c, ok := source.(io.Closer); ok {
		defer c.Close()
	}

	publisher, err := newPublisher(ctx, cfg.Sink, cfg.Encoding, logger)
	if err != nil {
		return fmt.Errorf("build publisher: %w", err)
	}
	defer publisher.Close()

	// The HTTP sink is an eventing (fire-and-forget) transport: no checkpoint
	// store, no resume. It runs the eventing pipeline (source → publish, drop on
	// failure) instead of the durable, checkpointed mirror pipeline.
	if cfg.Sink.Type == config.SinkHTTP {
		logger.Info("adapter starting (eventing)",
			"source", source.Name(),
			"sink", publisher.Name(),
			"source_type", string(cfg.Source.Type),
			"source_entity", string(cfg.Source.Entity),
			"sink_type", string(cfg.Sink.Type),
			"encoding", string(cfg.Encoding),
		)
		if err := eventing.Run(ctx, source, publisher, logger); err != nil {
			logger.Error("adapter stopped with error", "error", err)
			return err
		}
		logger.Info("adapter stopped cleanly")
		return nil
	}

	store, err := newCheckpointStore(ctx, cfg.Checkpoint, cfg.Sink, source.Name(), logger)
	if err != nil {
		return fmt.Errorf("build checkpoint store: %w", err)
	}
	defer store.Close()

	// Best-effort provisioning: when the store can create its own topic, make
	// sure it exists with cleanup.policy=compact rather than relying on a
	// broker's default, non-compacted auto-creation. The store still works
	// against a pre-existing or auto-created topic, so a failure here must warn,
	// not block startup.
	if p, ok := store.(checkpointProvisioner); ok {
		if err := p.EnsureTopic(ctx); err != nil {
			logger.Warn("could not provision checkpoint topic; relying on broker auto-create", "error", err)
		}
	}

	// Best-effort provisioning of the event topic: explicit creation avoids the
	// race where AllowAutoTopicCreation triggers broker-side creation but the
	// first produce arrives before the partition leader is elected.
	if p, ok := publisher.(publisherProvisioner); ok {
		if err := p.EnsureTopic(ctx); err != nil {
			logger.Warn("could not provision event topic; relying on broker auto-create", "error", err)
		}
	}

	// Best-effort provisioning of the JetStream stream: ensures the stream
	// exists before the first publish so messages are not lost to an
	// unconfigured server.
	if p, ok := publisher.(streamProvisioner); ok {
		if err := p.EnsureStream(ctx); err != nil {
			logger.Warn("could not provision event stream; stream may need to be created manually", "error", err)
		}
	}

	logger.Info("adapter starting",
		"source", source.Name(),
		"sink", publisher.Name(),
		"source_type", string(cfg.Source.Type),
		"source_entity", string(cfg.Source.Entity),
		"sink_type", string(cfg.Sink.Type),
		"encoding", string(cfg.Encoding),
	)

	err = mirror.Run(ctx, source, mirror.PassthroughRouter{}, publisher, store)
	if err != nil {
		logger.Error("adapter stopped with error", "error", err)
		return err
	}
	logger.Info("adapter stopped cleanly")
	return nil
}
