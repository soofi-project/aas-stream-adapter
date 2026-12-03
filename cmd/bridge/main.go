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
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

func main() {
	// `healthcheck` exists only in the adapter binary. Fail clearly instead of
	// starting a second full process inside a running container.
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Stderr.WriteString("healthcheck is not supported by this binary\n")
		os.Exit(2)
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
	for _, w := range append(cfg.Warnings, adapterOnlySettings(cfg)...) {
		logger.Warn("configuration warning", "warning", w)
	}

	// Cancel the root context on SIGINT/SIGTERM so the pipeline drains and shuts
	// down gracefully (the source closes its channel, run returns).
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("bridge exited with error", "error", err)
		os.Exit(1)
	}
}
