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
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

func main() {
	// `adapter healthcheck` is the container health check: it exits 0 once the
	// readiness marker exists. It runs before configuration loading on purpose,
	// so it needs nothing but READY_FILE and stays cheap.
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(ready.Healthcheck(os.Getenv))
	}

	// The configured log level is unknown until config.Load succeeds, but every
	// log line — including a config error — must still come out as JSON, so
	// install a JSON handler at the default level up front and reinstall it at
	// the configured level once cfg is available.
	logger := wiring.NewBootstrapLogger()
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		logger.Error("configuration error", "error", err)
		os.Exit(1)
	}

	logger = wiring.NewLogger(cfg.LogLevel)
	slog.SetDefault(logger)
	for _, w := range append(cfg.Warnings, bridgeOnlySettings(cfg, os.Getenv)...) {
		logger.Warn("configuration warning", "warning", w)
	}

	// Cancel the root context on SIGINT/SIGTERM so the pipeline drains and shuts
	// down gracefully (the source closes its channel, run returns).
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("adapter exited with error", "error", err)
		os.Exit(1)
	}
}
