// Command importer is the IN-mirror entry point (#78): it consumes IDTA
// change events from a message broker (the topic an OUT adapter publishes to)
// and applies each one to a target BaSyx AAS environment via its REST API,
// persisting its consumer offset in the broker so the pod stays stateless
// across restarts.
//
// All configuration comes from environment variables (see
// config.LoadImporter). The actual wiring lives in run (wiring.go); main only
// loads configuration, sets up logging and signal-driven graceful shutdown,
// and reports the exit status.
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
	cfg, err := config.LoadImporter()
	if err != nil {
		// The configured log level is unknown at this point, so log the
		// configuration error with the default logger and exit.
		slog.Error("configuration error", "error", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(logger)

	// Cancel the root context on SIGINT/SIGTERM so the pipeline drains and shuts
	// down gracefully (the consumer closes its channel, run returns).
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("importer exited with error", "error", err)
		os.Exit(1)
	}
}
