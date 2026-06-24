package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/kafka"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/conceptdescription"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/submodel"
)

// newSource constructs the SourceAdapter selected by the configuration.
//
// Only the MongoDB backend is wired so far (implementation priority: MongoDB
// first); CouchDB and PostgreSQL are accepted by config validation but rejected
// here until their adapters land.
func newSource(ctx context.Context, cfg config.SourceConfig, logger *slog.Logger) (mirror.SourceAdapter, error) {
	switch cfg.Type {
	case config.SourceMongoDB:
		return newMongoSource(ctx, cfg, logger)
	case config.SourceCouchDB, config.SourcePostgreSQL:
		return nil, fmt.Errorf("source backend %q is not yet implemented", cfg.Type)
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

// newPublisher constructs the Publisher selected by the configuration.
//
// Kafka is wired (#22); NATS (#20) and MQTT (#21) are filled in by their own
// tasks. Encoding (JSON/CBOR) is passed through so the publisher can honor
// PAYLOAD_ENCODING (#25).
func newPublisher(ctx context.Context, cfg config.SinkConfig, enc config.Encoding, logger *slog.Logger) (mirror.Publisher, error) {
	switch cfg.Type {
	case config.SinkKafka:
		return kafka.New(kafka.Config{
			URL:      cfg.URL,
			Topic:    cfg.Topic,
			Encoding: kafka.Encoding(enc),
			Logger:   logger,
		})
	case config.SinkNATS, config.SinkMQTT:
		return nil, fmt.Errorf("sink backend %q is not yet implemented", cfg.Type)
	default:
		return nil, fmt.Errorf("unknown sink backend %q", cfg.Type)
	}
}

// newCheckpointStore constructs the CheckpointStore selected by the
// configuration. The store lives in the sink's broker, so sink is passed for
// connection details once a backend is wired (NATS KV #50, Kafka #61).
func newCheckpointStore(ctx context.Context, cfg config.CheckpointConfig, sink config.SinkConfig, logger *slog.Logger) (mirror.CheckpointStore, error) {
	switch cfg.Type {
	case config.SinkNATS, config.SinkMQTT, config.SinkKafka:
		return nil, fmt.Errorf("checkpoint backend %q is not yet implemented", cfg.Type)
	default:
		return nil, fmt.Errorf("unknown checkpoint backend %q", cfg.Type)
	}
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

	store, err := newCheckpointStore(ctx, cfg.Checkpoint, cfg.Sink, logger)
	if err != nil {
		return fmt.Errorf("build checkpoint store: %w", err)
	}
	defer store.Close()

	logger.Info("adapter starting",
		"source", source.Name(),
		"sink", publisher.Name(),
		"source_type", string(cfg.Source.Type),
		"source_entity", string(cfg.Source.Entity),
		"sink_type", string(cfg.Sink.Type),
		"encoding", string(cfg.Encoding),
	)

	err = mirror.Run(ctx, source, publisher, store)
	if err != nil {
		logger.Error("adapter stopped with error", "error", err)
		return err
	}
	logger.Info("adapter stopped cleanly")
	return nil
}
