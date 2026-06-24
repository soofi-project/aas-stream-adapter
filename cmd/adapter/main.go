// Command adapter is the passthrough/mirror entry point: it watches an AAS
// backend database for changes and mirrors every observed change to a message
// broker, persisting its stream position so it can resume after a restart.
//
// All configuration comes from environment variables (see package config). The
// actual wiring lives in run (wiring.go); main only loads configuration, sets up
// logging and signal-driven graceful shutdown, and reports the exit status.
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
		logger.Error("adapter exited with error", "error", err)
		os.Exit(1)
	}
}
