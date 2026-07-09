package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// run is the composition root: it builds the broker IN consumer, the BaSyx
// apply client and the checkpoint store from cfg (via the shared wiring
// layer), then drives the mirroring pipeline until ctx is cancelled or the
// pipeline returns. Each component is closed on return.
//
// The importer is the OUT adapter's pipeline run in reverse: the broker is the
// source, the target AAS environment is the sink, and the checkpoint store
// lives in the source broker (the importer's only broker connection) so the
// pod stays stateless. Idempotent apply (#81) and echo suppression (#82) live
// in the apply client; the pipeline itself is the unchanged mirror.Run.
//
// It returns the first construction or pipeline error so main can exit
// non-zero and let the orchestrator restart the process from the last stored
// checkpoint.
func run(ctx context.Context, cfg *config.ImporterConfig, logger *slog.Logger) error {
	source, err := wiring.NewInSource(cfg.Source, logger)
	if err != nil {
		return fmt.Errorf("build source: %w", err)
	}
	// SourceAdapter does not require Close, but the NATS consumer holds a
	// connection that must be drained.
	if c, ok := source.(io.Closer); ok {
		defer c.Close()
	}

	applier, err := wiring.NewApplier(cfg.TargetURL, logger)
	if err != nil {
		return fmt.Errorf("build applier: %w", err)
	}
	defer applier.Close()

	// The checkpoint store connects to the source broker: the sink of this
	// pipeline is the AAS REST API, which cannot hold a stream position.
	store, err := wiring.NewCheckpointStore(ctx, cfg.Checkpoint,
		config.SinkConfig{Type: cfg.Source.Type, URL: cfg.Source.URL},
		source.Name(), logger)
	if err != nil {
		return fmt.Errorf("build checkpoint store: %w", err)
	}
	defer store.Close()

	wiring.Provision(ctx, store, applier, logger)

	logger.Info("importer starting",
		"source", source.Name(),
		"sink", applier.Name(),
		"source_type", string(cfg.Source.Type),
		"source_topic", cfg.Source.Topic,
		"target_url", cfg.TargetURL,
	)

	err = mirror.Run(ctx, source, mirror.PassthroughRouter{}, applier, store)
	if err != nil {
		logger.Error("importer stopped with error", "error", err)
		return err
	}
	logger.Info("importer stopped cleanly")
	return nil
}
