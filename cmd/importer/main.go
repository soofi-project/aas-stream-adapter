// Command importer is the IN-mirror entry point: it consumes IDTA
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
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

func main() {
	// `healthcheck` exists only in the adapter binary. Fail clearly instead of
	// starting a second full process inside a running container.
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Stderr.WriteString("healthcheck is not supported by this binary\n")
		os.Exit(2)
	}

	// The configured log level is unknown until config.LoadImporter succeeds,
	// but every log line — including a config error — must still come out as
	// JSON, so install a JSON handler at the default level up front and
	// reinstall it at the configured level once cfg is available.
	logger := wiring.NewBootstrapLogger()
	slog.SetDefault(logger)

	cfg, err := config.LoadImporter()
	if err != nil {
		logger.Error("configuration error", "error", err)
		os.Exit(1)
	}

	logger = wiring.NewLogger(cfg.LogLevel)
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
