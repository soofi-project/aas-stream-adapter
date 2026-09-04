package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/eventing"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// run is the composition root: it builds the source, publisher and checkpoint
// store from cfg (via the shared wiring layer), then drives the mirroring
// pipeline until ctx is cancelled or the pipeline returns. Each component is
// closed on return.
//
// It returns the first construction or pipeline error so main can exit non-zero
// and let the orchestrator restart the process from the last stored checkpoint.
func run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	spans, stopSpans := wiring.NewSpanRecorder(*cfg, logger)
	defer stopSpans()
	source, err := wiring.NewSource(ctx, cfg.Source, logger, spans)
	if err != nil {
		return fmt.Errorf("build source: %w", err)
	}
	// SourceAdapter does not require Close, but the MongoDB adapters hold a
	// client connection that must be released.
	if c, ok := source.(io.Closer); ok {
		defer c.Close()
	}

	publisher, err := wiring.NewPublisher(cfg.Sink, cfg.Encoding, logger)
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
		if err := eventing.Run(ctx, source, publisher, logger, spans); err != nil {
			// Not logged here: main logs every non-nil error returned from run.
			return err
		}
		logger.Info("adapter stopped cleanly")
		return nil
	}

	store, err := wiring.NewCheckpointStore(cfg.Checkpoint, cfg.Sink, source.Name(), logger)
	if err != nil {
		return fmt.Errorf("build checkpoint store: %w", err)
	}
	defer store.Close()

	wiring.Provision(ctx, store, publisher, logger)

	logger.Info("adapter starting",
		"source", source.Name(),
		"sink", publisher.Name(),
		"source_type", string(cfg.Source.Type),
		"source_entity", string(cfg.Source.Entity),
		"sink_type", string(cfg.Sink.Type),
		"encoding", string(cfg.Encoding),
	)

	err = mirror.Run(ctx, source, mirror.PassthroughRouter{}, publisher, store, spans)
	if err != nil {
		// Not logged here: main logs every non-nil error returned from run.
		return err
	}
	logger.Info("adapter stopped cleanly")
	return nil
}
