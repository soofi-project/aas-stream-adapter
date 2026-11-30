package mirror

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/measure"
)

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
// stay behind the resume point (the PostgreSQL replica deletes delivered outbox
// rows on it). A failed Store is never confirmed.
//
// A router implementing RoutedConfirmer is told the CommitID of every commit
// right after the store of the commit's last item (MoreInCommit false)
// succeeds, so a downstream waiter (the route index Maintainer deferring a
// delete's registration cleanup) knows exactly when this pipeline has
// finished with the whole commit.
//
// A publisher implementing SinkSelector is a set of sinks: each outgoing event
// is published on the sink Select returns for its BrokerRef (PublishTo on that
// sink when the event carries a topic and the sink supports it). The item's
// checkpoint is still stored once, after every event of the item was
// acknowledged by its sink, so a commit whose events went to several sinks is
// stored only when all of them confirmed. If one sink fails after another
// accepted its event, Run returns the error with the checkpoint unchanged and
// the restarted pipeline publishes the item again: the sink that accepted it
// sees it twice, as after a crash between publish and store.
//
// When spans is non-nil it is fed a publish span per outgoing event and a store
// span per stored checkpoint, both attributed to the item's commit time, so the
// pipeline's share of an event's latency is measurable (see package measure).
// A nil spans disables recording with zero overhead.
//
// Any error from Load, Start, Route, Publish or Store is returned to the caller
// so the process can exit and be restarted (e.g. by Kubernetes), resuming from
// the last stored checkpoint. A source channel that closes without ctx being
// cancelled means the backend stream dropped, and Run returns
// ErrSourceTerminated so the process restarts. Run returns nil when ctx is
// cancelled, also while an item is mid-flight (a SIGTERM racing
// Route/Publish/Store must still shut down cleanly rather than surface the
// resulting context.Canceled as a fatal error).
func Run(ctx context.Context, src SourceAdapter, router Router, pub Publisher, store CheckpointStore, spans measure.Recorder) error {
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

	// Likewise resolved once: a plain publisher is the only sink, and the
	// event's BrokerRef is not consulted.
	sel, _ := pub.(SinkSelector)

	// Likewise resolved once: the assertion is per-source, not per-item, and a
	// source that does not care about durability simply gets no callback.
	cc, _ := src.(CheckpointConfirmer)

	// Likewise resolved once: a router that does not need an out-of-band
	// happens-before signal (e.g. the passthrough mirror) simply gets no
	// barrier check, at zero cost.
	eb, _ := router.(EventBarrier)

	// Likewise resolved once: a router with no downstream waiter for its own
	// progress (e.g. the passthrough mirror) simply gets no confirmation
	// calls, at zero cost.
	rc, _ := router.(RoutedConfirmer)

	sourceName := src.Name()

	for it := range items {
		// commitTime attributes the publish/store spans to the commit that
		// caused them; it is the join key the ordering harness matches against
		// its ground truth (the backend's unique commit id when there is one,
		// else this instant). A checkpoint-only item has no event and therefore
		// no commit time — the zero value keeps such spans unjoinable, which is
		// fine since they produce no broker message for the harness to match.
		commitTime := time.Time{}
		if !it.CheckpointOnly {
			commitTime = it.Event.OccurredAt()

			if eb != nil {
				if err := eb.Await(ctx, it.Event, it.CommitID); err != nil {
					return shutdownOrErr(ctx, err)
				}
			}

			routed, err := router.Route(ctx, it.Event)
			if err != nil {
				return shutdownOrErr(ctx, err)
			}
			for i := range routed {
				out := &routed[i]
				// Stamp the commit identifier after routing so every outgoing
				// event of this change — including ones the Router synthesized
				// from it — carries the same correlation identifier on the
				// wire.
				out.Envelope.CommitID = it.CommitID
				target, targetTopics, sinkName := pub, tp, ""
				if sel != nil {
					sinkName, target = sel.Select(out.BrokerRef)
					targetTopics, _ = target.(TopicPublisher)
				}
				pubBegin := time.Now()
				pubCtx, cancel := context.WithTimeout(ctx, defaultPublishTimeout)
				if out.Topic != "" && targetTopics != nil {
					err = targetTopics.PublishTo(pubCtx, out.Topic, out.Event, out.Envelope)
				} else {
					err = target.Publish(pubCtx, out.Event, out.Envelope)
				}
				cancel()
				if err != nil {
					return shutdownOrErr(ctx, describePublishError(err, out, target, sinkName))
				}
				if spans != nil {
					spans.RecordSpan(measure.Span{
						Name:       measure.SpanPublish,
						Source:     sourceName,
						CommitTime: commitTime,
						CommitID:   it.CommitID,
						Begin:      pubBegin,
						End:        time.Now(),
						Sink:       sinkName,
					})
				}
			}
		}
		// Stored only after the loop: the item counts as delivered once every
		// sink it went to has confirmed its events. A failure on any of them
		// returned above with the checkpoint unchanged.
		storeBegin := time.Now()
		if err := store.Store(ctx, it.Checkpoint); err != nil {
			return shutdownOrErr(ctx, err)
		}
		if spans != nil {
			spans.RecordSpan(measure.Span{
				Name:       measure.SpanStore,
				Source:     sourceName,
				CommitTime: commitTime,
				CommitID:   it.CommitID,
				Begin:      storeBegin,
				End:        time.Now(),
			})
		}
		if cc != nil {
			cc.ConfirmCheckpoint(it.Checkpoint)
		}
		// Only the commit's last item proves the whole commit was routed:
		// confirming earlier would release a waiter (the Maintainer's
		// deferred delete removal) while later items of the same commit
		// still need the registrations it removes.
		if rc != nil && !it.MoreInCommit {
			rc.ConfirmRouted(it.CommitID)
		}
	}

	// If the context is cancelled (e.g. SIGINT/SIGTERM) return nil so the
	// process shuts down cleanly. Otherwise the source channel closed
	// unexpectedly, meaning the backend stream dropped — return an error so
	// the orchestrator restarts.
	return shutdownOrErr(ctx, ErrSourceTerminated)
}

// shutdownOrErr treats a cancelled ctx as a clean shutdown even when the
// operation that observed the cancellation returned its own error (e.g.
// context.Canceled propagated through a client library), so a SIGTERM/SIGINT
// racing an in-flight Route/Publish/Store never surfaces as a fatal error.
func shutdownOrErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// destination names where an event was headed: the routed topic, else the
// publisher's own default (its Name), followed by the sink's name when the
// publisher is a set of sinks.
func destination(pub Publisher, topic, sinkName string) string {
	d := topic
	if d == "" {
		d = pub.Name()
	}
	if sinkName != "" {
		d += " on sink " + sinkName
	}
	return d
}

// describePublishError explains a failed publish. An oversize event is
// described by describeOversize, naming the destination and, with a set of
// sinks, the sink. Any other error is wrapped with the sink's name when there
// is one and returned unchanged when the publisher is the only sink.
func describePublishError(err error, out *RoutedEvent, target Publisher, sinkName string) error {
	if errors.Is(err, ErrEventTooLarge) {
		return describeOversize(err, out.Event, out.Envelope, destination(target, out.Topic, sinkName))
	}
	if sinkName != "" {
		return fmt.Errorf("sink %s: %w", sinkName, err)
	}
	return err
}

// describeOversize turns an ErrEventTooLarge into an error that names the
// entity, change type, commit, destination and the setting to raise. The
// caller's top-level handler logs it once at ERROR. The pipeline still halts
// without storing the checkpoint, so after the limit is raised and the process
// restarted the same change goes through. Any other error is returned unchanged.
func describeOversize(err error, ev event.Event, env event.Envelope, topic string) error {
	commitID := env.CommitID
	if !errors.Is(err, ErrEventTooLarge) {
		return err
	}
	entity := "unknown"
	if payload, perr := event.ToIDTAPayload(ev, env, event.LoadChangeTypeSemantics()); perr == nil {
		if id := event.ObservableReferenceID(payload.ObservableReference); id != "" {
			entity = id
		}
	}
	hint := ""
	var tl *EventTooLargeError
	if errors.As(err, &tl) {
		hint = tl.Hint
	}
	return fmt.Errorf("event for entity %q (change %s, commit %q) to %s exceeds the broker message size limit, halting without advancing the checkpoint: %w; raise the limit (%s) on broker and producer and restart, the change is retried from the stored checkpoint",
		entity, ev.ChangeType(), commitID, topic, err, hint)
}
