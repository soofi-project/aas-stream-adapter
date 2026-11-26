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
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"

	"github.com/soofi-project/aas-stream-adapter/internal/measure"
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
// and be restarted). Run returns nil when ctx is cancelled (clean shutdown), and
// mirror.ErrSourceTerminated when the source channel closes unexpectedly while
// ctx is still live, so the orchestrator restarts a dropped live-notification
// stream instead of the process exiting 0 with the stream silently dead.
//
// Checkpoint-only items (a change that produced no event) advance the
// confirmation callback but are never published — there is nothing to push, and
// publishing the zero event would spam a downstream REST subscriber with empty
// payloads.
//
// When spans is non-nil a publish span is recorded per successfully published
// event, so the HTTP push path reports its broker round-trip time like the
// mirror pipeline does (see package measure). A failed publish records nothing:
// the span would measure the retry sleep, not the round trip. A nil spans
// disables recording with zero overhead.
func Run(ctx context.Context, src mirror.SourceAdapter, pub mirror.Publisher, logger *slog.Logger, spans measure.Recorder) error {
	if logger == nil {
		logger = slog.Default()
	}

	items, err := src.Start(ctx, nil)
	if err != nil {
		return err
	}

	sourceName := src.Name()

	// Sources that gate state on checkpoint durability still have to be told,
	// even though nothing here is durable. There is no resume point to stay
	// behind — this loop restarts at the live tail — so every item is as
	// confirmed as it will ever get, published or dropped. Staying silent would
	// leave such a source holding that state, and its log, indefinitely.
	cc, _ := src.(mirror.CheckpointConfirmer)

	for it := range items {
		if !it.CheckpointOnly {
			begin := time.Now()
			err := pub.Publish(ctx, it.Event, event.Envelope{CommitID: it.CommitID})
			if err == nil && spans != nil {
				spans.RecordSpan(measure.Span{
					Name:       measure.SpanPublish,
					Source:     sourceName,
					CommitTime: it.Event.OccurredAt(),
					CommitID:   it.CommitID,
					Begin:      begin,
					End:        time.Now(),
				})
			}
			if err != nil {
				// A cancelled context means the adapter is shutting down, not that
				// the subscriber failed — stop quietly instead of logging a spurious
				// "publish failed" warning for every in-flight event.
				if ctx.Err() != nil {
					break
				}
				logger.Warn("eventing: publish failed, dropping event (fire-and-forget)",
					"error", err, "sink", pub.Name())
			}
		}
		if cc != nil {
			cc.ConfirmCheckpoint(it.Checkpoint)
		}
	}

	if ctx.Err() != nil {
		return nil
	}
	return mirror.ErrSourceTerminated
}
