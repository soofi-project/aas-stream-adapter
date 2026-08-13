package mirror

import "context"

// Run drives the sequential mirroring pipeline until the source stream ends or
// an error occurs.
//
// It loads the last stored checkpoint, starts the source resuming behind it,
// then processes each StreamItem strictly in order: route the event through the
// Router policy, publish every outgoing event the Router returned, and only
// after the broker has acknowledged all of them store the item's checkpoint.
// The checkpoint therefore never advances before a successful publish, which
// bounds the crash window to at most one re-published change (at-least-once
// delivery; consumers must apply changes idempotently). A dropped event (Router
// returns nothing) still advances the checkpoint so it is not replayed.
//
// A source implementing CheckpointConfirmer is told about each stored
// checkpoint right after the store succeeds, so it can advance state that must
// stay behind the resume point (see the PostgreSQL identity index). A failed
// Store is never confirmed.
//
// Any error from Load, Start, Route, Publish or Store is returned to the caller
// so the process can exit and be restarted (e.g. by Kubernetes), resuming from
// the last stored checkpoint. Run returns nil when the source channel closes
// cleanly without ctx being cancelled.
func Run(ctx context.Context, src SourceAdapter, router Router, pub Publisher, store CheckpointStore) error {
	from, err := store.Load(ctx)
	if err != nil {
		return err
	}

	items, err := src.Start(ctx, from)
	if err != nil {
		return err
	}

	// A routed topic override is only honored when the publisher supports
	// per-message topics; otherwise the pipeline silently falls back to the
	// sink's default topic (Run has no logger — routers that produce overrides
	// warn about unmappable destinations themselves).
	tp, _ := pub.(TopicPublisher)

	// Likewise resolved once: the assertion is per-source, not per-item, and a
	// source that does not care about durability simply gets no callback.
	cc, _ := src.(CheckpointConfirmer)

	for it := range items {
		if !it.CheckpointOnly {
			routed, err := router.Route(ctx, it.Event)
			if err != nil {
				return err
			}
			for _, out := range routed {
				pubCtx, cancel := context.WithTimeout(ctx, defaultPublishTimeout)
				if out.Topic != "" && tp != nil {
					err = tp.PublishTo(pubCtx, out.Topic, out.Event)
				} else {
					err = pub.Publish(pubCtx, out.Event)
				}
				cancel()
				if err != nil {
					return err
				}
			}
		}
		if err := store.Store(ctx, it.Checkpoint); err != nil {
			return err
		}
		if cc != nil {
			cc.ConfirmCheckpoint(it.Checkpoint)
		}
	}

	// If the context is cancelled (e.g. SIGINT/SIGTERM) return nil so the
	// process shuts down cleanly. Otherwise the source channel closed
	// unexpectedly, meaning the backend stream dropped — return an error so
	// the orchestrator restarts.
	if ctx.Err() != nil {
		return nil
	}
	return ErrSourceTerminated
}
