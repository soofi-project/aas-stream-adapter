package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

// importerCheckpointName derives the checkpoint key from the source name and
// the target URL. The checkpoint store lives in the source broker (see run's
// doc comment), which two importer instances mirroring the same SOURCE_TOPIC
// into two different TARGET_URLs (e.g. staging and DR) would otherwise share
// by default: source.Name() alone (e.g. "kafka-in:aas-events") is identical
// for both, so without a target-derived suffix they would silently overwrite
// each other's consumer offset in the shared default checkpoint topic/bucket.
// Parallel to cmd/bridge's bridgeCheckpointName, which solves the same class
// of collision between cmd/bridge and cmd/adapter.
func importerCheckpointName(sourceName, targetURL string) string {
	return sourceName + "-" + sanitizeForCheckpointKey(targetURL)
}

// sanitizeForCheckpointKey keeps the checkpoint-key-safe subset of s
// (letters, digits, '-', '_', '.') and replaces everything else — scheme
// separators, port colons, path slashes — with '-', so a URL-derived suffix
// stays a valid key across every checkpoint backend (MQTT topic segment,
// NATS JetStream KV key, Kafka message key).
func sanitizeForCheckpointKey(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			return r
		default:
			return '-'
		}
	}, s)
}

// run is the composition root: it builds the broker IN consumer, the BaSyx
// apply client and the checkpoint store from cfg (via the shared wiring
// layer), then drives the mirroring pipeline until ctx is cancelled or the
// pipeline returns. Each component is closed on return.
//
// The importer is the OUT adapter's pipeline run in reverse: the broker is the
// source, the target AAS environment is the sink, and the checkpoint store
// lives in the source broker (the importer's only broker connection) so the
// pod stays stateless. Idempotent apply and echo suppression live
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
	store, err := wiring.NewCheckpointStore(cfg.Checkpoint,
		config.SinkConfig{Type: cfg.Source.Type, URL: cfg.Source.URL},
		importerCheckpointName(source.Name(), cfg.TargetURL), logger)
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

	err = mirror.Run(ctx, source, mirror.PassthroughRouter{}, applier, store, nil)
	if err != nil {
		// Not logged here: main logs every non-nil error returned from run.
		return err
	}
	logger.Info("importer stopped cleanly")
	return nil
}
