// Command bridge is the BasicEventElement-driven entry point: it watches the
// AAS backend database's submodel collection for changes and publishes only
// what a BasicEventElement in the model subscribes to, addressed at the
// destination (messageTopic) the subscribing element declares. This is the
// model-driven counterpart to cmd/adapter's passthrough mirror — same plumbing
// (sources, sinks, checkpoints, event model), different routing policy.
//
// All configuration comes from environment variables (see package config, plus
// INDEX_CHECKPOINT_PATH for the route index maintainer). The actual wiring
// lives in run (wiring.go); main only loads configuration, sets up logging and
// signal-driven graceful shutdown, and reports the exit status.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		// The configured log level is unknown at this point, so log the
		// configuration error with the default logger and exit.
		slog.Error("configuration error", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(logger)

	// Cancel the root context on SIGINT/SIGTERM so the pipeline drains and shuts
	// down gracefully (the source closes its channel, run returns).
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("bridge exited with error", "error", err)
		os.Exit(1)
	}
}
