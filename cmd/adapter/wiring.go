package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/eventing"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// bridgeOnlySettings returns a warning for each cmd/bridge setting that is set
// for the adapter, which ignores it: the adapter routes every event to its
// one sink and has no registration index. A blank value counts as unset.
// INDEX_CHECKPOINT_PATH is not checked: the Dockerfile sets it in every image,
// so it would warn on every containerised start.
func bridgeOnlySettings(cfg *config.Config, getenv func(string) string) []string {
	var warnings []string
	if cfg.Perspective != config.PerspectiveChange {
		warnings = append(warnings, fmt.Sprintf("EVENT_PERSPECTIVE=%s applies to cmd/bridge only; the adapter delivers every change as it is", cfg.Perspective))
	}
	for _, k := range []string{"ROUTE_INDEX_BARRIER_TIMEOUT", "ROUTE_INDEX_DELETE_BARRIER_TIMEOUT"} {
		if strings.TrimSpace(getenv(k)) != "" {
			warnings = append(warnings, k+" applies to cmd/bridge only and is ignored by the adapter")
		}
	}
	return warnings
}

// run is the composition root: it builds the source, publisher and checkpoint
// store from cfg (via the shared wiring layer), then drives the mirroring
// pipeline until ctx is cancelled or the pipeline returns. Each component is
// closed on return.
//
// It returns the first construction or pipeline error so main can exit non-zero
// and let the orchestrator restart the process from the last stored checkpoint.
func run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	// The adapter publishes every event to its one sink; a sink map selects
	// sinks by a BasicEventElement's messageBroker, which only the bridge
	// reads.
	if cfg.Sinks != nil {
		return fmt.Errorf("SINKS_FILE is only supported by cmd/bridge: the adapter publishes to the one sink SINK_TYPE, SINK_URL and SINK_TOPIC configure")
	}
	// The readiness marker is removed before anything is built, so a stale file
	// from a previous run never reports ready, and again on the way out.
	if cfg.ReadyFile != "" {
		if err := ready.Remove(cfg.ReadyFile); err != nil {
			return err
		}
		// Fail the start rather than run forever without being able to say so.
		if err := ready.CheckWritable(cfg.ReadyFile); err != nil {
			return err
		}
		defer ready.Remove(cfg.ReadyFile) //nolint:errcheck // best effort at shutdown
	}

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

	// The marker is written only once the source says it is observing changes.
	if cfg.ReadyFile != "" {
		registerReady(source, cfg.ReadyFile, logger)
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

// registerReady makes the source write the marker file once it observes
// changes. A source that cannot signal never writes it, so a health check on
// the file fails loudly instead of reporting a readiness it cannot know.
func registerReady(source mirror.SourceAdapter, path string, logger *slog.Logger) {
	n, ok := source.(mirror.ReadyNotifier)
	if !ok {
		logger.Warn("READY_FILE is set but the source cannot signal readiness", "source", source.Name())
		return
	}
	n.OnReady(func() {
		if err := ready.Write(path); err != nil {
			logger.Error("write readiness marker failed", "path", path, "error", err)
			return
		}
		logger.Info("source ready", "source", source.Name(), "marker", path)
	})
}
