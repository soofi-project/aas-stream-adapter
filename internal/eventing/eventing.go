// Package eventing drives the fire-and-forget event push path: it reads changes
// from a source and publishes each one, without a checkpoint store.
//
// This is the counterpart to package mirror. The mirror pipeline is a durable,
// at-least-once mirror: it checkpoints stream position after every successful
// publish so a restart resumes exactly where it left off. The eventing pipeline
// is a live notification stream (the IDTA HTTP REST push scenario): there is no
// broker to hold a checkpoint, so it starts at the live tail on every start and
// never resumes. A publish that ultimately fails is logged and dropped rather
// than halting the loop — a slow or absent subscriber must not stall the source.
//
// It reuses the SourceAdapter and Publisher contracts from package mirror; those
// are shared plumbing, not mirror-specific.
package eventing

import (
	"context"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Run drives the fire-and-forget eventing loop until the source stream ends or
// ctx is cancelled.
//
// The source is started at the live tail (from == nil): there is no checkpoint,
// so pre-existing data is not backfilled and downtime is not recovered. Each
// observed event is published best-effort; a Publish error is logged and the
// event is dropped so the loop keeps up with the live stream.
//
// A failure to start the source is returned to the caller (the process can exit
// and be restarted). Run returns nil when the source channel closes cleanly, or
// ctx.Err() when the context is cancelled.
func Run(ctx context.Context, src mirror.SourceAdapter, pub mirror.Publisher, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}

	items, err := src.Start(ctx, nil)
	if err != nil {
		return err
	}

	for it := range items {
		if err := pub.Publish(ctx, it.Event); err != nil {
			// A cancelled context means the adapter is shutting down, not that
			// the subscriber failed — stop quietly instead of logging a spurious
			// "publish failed" warning for every in-flight event.
			if ctx.Err() != nil {
				break
			}
			logger.Warn("eventing: publish failed, dropping event (fire-and-forget)",
				"error", err, "sink", pub.Name())
			continue
		}
	}

	return ctx.Err()
}
