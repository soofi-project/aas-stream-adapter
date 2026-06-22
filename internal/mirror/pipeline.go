package mirror

import "context"

// Run drives the sequential mirroring pipeline until the source stream ends or
// an error occurs.
//
// It loads the last stored checkpoint, starts the source resuming behind it,
// then processes each StreamItem strictly in order: publish the event, and
// only after the broker has acknowledged, store the item's checkpoint. The
// checkpoint therefore never advances before a successful publish, which
// bounds the crash window to at most one re-published event (at-least-once
// delivery; consumers must apply changes idempotently).
//
// Any error from Load, Start, Publish or Store is returned to the caller so the
// process can exit and be restarted (e.g. by Kubernetes), resuming from the
// last stored checkpoint. Run returns nil when the source channel closes
// cleanly without ctx being cancelled.
func Run(ctx context.Context, src SourceAdapter, pub Publisher, store CheckpointStore) error {
	from, err := store.Load(ctx)
	if err != nil {
		return err
	}

	items, err := src.Start(ctx, from)
	if err != nil {
		return err
	}

	for it := range items {
		if err := pub.Publish(ctx, it.Event); err != nil {
			return err
		}
		if err := store.Store(ctx, it.Checkpoint); err != nil {
			return err
		}
	}

	return ctx.Err()
}
