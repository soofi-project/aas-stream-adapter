package route

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// BasicEventElementRouter is the routing policy of the bridge (cmd/bridge):
// an observed change is published only if a BasicEventElement in the Index
// subscribes to it, and each match is addressed at the destination the
// subscribing element declares (messageTopic / messageBroker).
//
// Routable events are Submodel events (matched via Index.Lookup /
// LookupSubmodel), AAS events (matched via Index.LookupAAS, change
// perspective only — the observable perspective has no AAS-level lifecycle
// translation yet and drops them), and ConceptDescription events (matched via
// Index.LookupConceptDescription, same change-perspective-only restriction).
//
// Matching uses the event's element path when available
// (element-granular): an SME-level event carrying ElementIDShortPath is matched via
// Index.Lookup with ancestor- and descendant-path expansion — an event
// at container granularity also reaches registrations observing deeper paths
// below it, delivered at the event's native granularity. A submodel-level
// event (empty path) falls back to Index.LookupSubmodel so registrations with
// a non-empty observed path are not silently dropped.
//
// For SmUpdated events carrying a full submodel, the router attempts SME
// expansion: the snapshot differ (differ.go) compares the current submodel
// elements with the last-known snapshot of that submodel and the router
// emits per-element events instead of a single SmUpdated. Snapshots are
// stored on SmCreated / SmUpdated and evicted on SmDeleted.
type BasicEventElementRouter struct {
	// Index is the routing table of BasicEventElement registrations. Required.
	Index *Index
	// Cache is the materialized observed-subtree cache PerspectiveObservable's
	// relChangeBelow case reads from (perspective.go, observed_cache.go). Fed
	// by the route index Maintainer from its own whole-document stream. nil
	// disables it: relChangeBelow falls back to the changed child only.
	Cache *ObservedCache
	// Log receives drop/diagnostic messages. Defaults to slog.Default().
	Log *slog.Logger

	// Perspective selects what is delivered per matched registration:
	// PerspectiveChange (zero value "" behaves the same) delivers the event at
	// its native granularity, PerspectiveObservable translates it into the
	// registered observable's lifecycle. See perspective.go.
	Perspective Perspective

	// Barrier, when set, gates SmCreated/SmUpdated events on the route index
	// Maintainer's watermark having applied the same commit, closing the
	// create/update direction of the Maintainer/Pipeline race: Await blocks
	// until the Maintainer's Applied watermark has passed the commit, so
	// Route never races the Maintainer's own Index.Apply for a commit that
	// could still be in flight. nil preserves today's behavior (no barrier,
	// Await is a no-op).
	Barrier *Watermark
	// BarrierTimeout bounds how long Await blocks on Barrier before
	// proceeding anyway (logged as a barrier_timeout warning). Zero uses
	// defaultBarrierTimeout.
	BarrierTimeout time.Duration

	// Routed, when set, is advanced (via ConfirmRouted) with the CommitID of
	// every stream item once the pipeline has finished processing it. The
	// route index Maintainer awaits it before removing a deleted submodel's
	// registrations, closing the mirror-image (delete) direction of the
	// Maintainer/Pipeline race: without this, a delete can be silently and
	// permanently dropped if the Maintainer's cleanup runs before the
	// Pipeline routes the same delete. nil preserves today's behavior (no
	// downstream waiter, ConfirmRouted is a no-op).
	Routed *Watermark

	// ChangeTypes is the adapter's change-type vocabulary. A BasicEventElement
	// whose semanticId is one of these IRIs (or one of the Discussion Paper's
	// DiscussionPaperEvent* IRIs) reports only that kind of change; every other
	// BEE reports all changes. Zero loads the vocabulary from the environment
	// (event.LoadChangeTypeSemantics), as the publishers do.
	ChangeTypes event.ChangeTypeSemantics

	// setupOnce builds the parts below from the exported configuration on
	// the first Route, Await or ConfirmRouted. The exported fields (and, when
	// Log is nil, slog.Default and the change-type environment) are read only
	// then, so they must be set before the router is used; cmd/bridge and the
	// tests build it as a literal and never change it afterwards.
	setupOnce sync.Once
	log       *slog.Logger
	// disp turns matched registrations into outgoing events (dispatch.go).
	disp dispatcher
	// gate is the commit coordination with the route index Maintainer
	// (gate.go). It belongs to this router's pipeline alone: each pipeline
	// needs its own router instance, sharing only the Index.
	gate commitGate
	// snapshots is the memory behind SME expansion (differ.go), fed from
	// this pipeline's own stream. Only submodels with a registration are
	// kept; wire Index.SetOnSubmodelEmptied to EvictSubmodelSnapshot so a
	// submodel losing its last registration is evicted.
	snapshots snapshotDiffer

	// droppedAfterBarrier counts zero-match SmCreated/SmUpdated events of a
	// submodel that declares a BasicEventElement, seen after the barrier was
	// satisfied (or with no barrier configured): the signature of a
	// registration gap. Exported via DroppedAfterBarrierCount.
	droppedAfterBarrier int64
}

// setup wires the router's parts from its exported configuration, once.
func (r *BasicEventElementRouter) setup() {
	r.setupOnce.Do(func() {
		r.log = r.Log
		if r.log == nil {
			r.log = slog.Default()
		}
		sem := r.ChangeTypes
		if sem == (event.ChangeTypeSemantics{}) {
			sem = event.LoadChangeTypeSemantics()
		}
		r.disp.cache = r.Cache
		r.disp.vocab = newChangeTypeVocabulary(sem)
		r.gate.applied = r.Barrier
		r.gate.timeout = r.BarrierTimeout
		r.gate.routed = r.Routed
		r.gate.gateElementEvents = r.Cache != nil && r.Perspective == PerspectiveObservable
		r.gate.log = r.log
	})
}

// Route implements mirror.Router. Registrations with an identical destination
// (messageTopic, messageBroker) are deduplicated into a single outgoing event,
// and the fan-out of one DB event is emitted in hierarchical lifecycle order
// (see ordering.go). A non-empty messageBroker
// reference cannot be mapped to a sink yet (there is exactly one configured
// sink); it is surfaced as a warning and the event is published to the default
// sink rather than dropped.
//
// For SmUpdated events carrying a full submodel, Route tries SME expansion:
// it compares the current submodel elements with the last-known snapshot and
// emits per-element events instead of the collapsed SmUpdated. Without a
// snapshot (first event after restart, or no SmCreated seen) it falls back to
// the original submodel-granular routing.
func (r *BasicEventElementRouter) Route(ctx context.Context, ev event.Event) ([]mirror.RoutedEvent, error) {
	r.setup()
	log := r.log

	// Consume the outcome of the Await call mirror.Run made immediately
	// before this Route call (see EventBarrier), unconditionally, so it never
	// leaks into some later, unrelated Route call. The value is only threaded
	// into the submodel path; Await is a no-op for AAS and ConceptDescription
	// events, so it is drained here and discarded for them.
	barrierTimedOut := r.gate.consumeTimedOut()

	if aasEv, ok := ev.(*event.AasEvent); ok {
		if aasEv == nil {
			return nil, nil
		}
		return finishRouted(r.routeAasEvent(ctx, aasEv, log)), nil
	}

	if cdEv, ok := ev.(*event.ConceptDescriptionEvent); ok {
		if cdEv == nil {
			return nil, nil
		}
		return finishRouted(r.routeConceptDescriptionEvent(ctx, cdEv, log)), nil
	}

	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil {
		log.DebugContext(ctx, "route: dropping non-routable event",
			"event_type", fmt.Sprintf("%T", ev))
		return nil, nil
	}

	submodelID := submodelIDOf(sme)
	if submodelID == "" {
		log.WarnContext(ctx, "route: dropping submodel event without submodel id",
			"change_type", sme.ChangeType())
		return nil, nil
	}

	// For SmUpdated: try SME expansion BEFORE updating the snapshot, so the
	// old snapshot is still available for diffing.
	if sme.Type == event.SmUpdated && sme.Submodel != nil {
		if expanded, curr := r.trySMEExpansion(ctx, sme, submodelID, log); curr != nil {
			// The diff found changed elements: they are the whole change, so
			// exactly their events go out, none at all when no registration
			// observes them. Falling back to submodel-level routing here
			// would hand an SmUpdated to observers of elements that did not
			// change. curr is the snapshot expand diffed with; storing it
			// saves observe a second full JSON-marshal of every element.
			r.snapshots.store(submodelID, curr)
			return finishRouted(expanded), nil
		}
	}

	// Keep the snapshot in step (store for Created/Updated, evict for
	// Deleted, patch for element events). For SmUpdated this also runs after
	// the expansion attempt failed or was not applicable.
	r.snapshots.observe(sme, submodelID, r.Index.IsObservedSubmodel(submodelID))

	// Fallback: submodel-granular routing.
	return finishRouted(r.routeToDestinations(ctx, sme, submodelID, sme.ElementIDShortPath, barrierTimedOut, log)), nil
}

// submodelIDOf extracts the submodel id from a SubmodelEvent: SME-level
// events populate SubmodelID directly, while SM-level events carry it only
// via the (possibly id-only synthesised) Submodel.
func submodelIDOf(sme *event.SubmodelEvent) string {
	if sme.SubmodelID != "" {
		return sme.SubmodelID
	}
	if sme.Submodel != nil {
		return sme.Submodel.ID()
	}
	return ""
}

// Await implements mirror.EventBarrier: it blocks SmCreated/SmUpdated events
// on Barrier having applied the same commit, closing the create/update
// direction of the Maintainer/Pipeline race. SmDeleted is a no-op — that
// direction is closed on the Maintainer side instead, see
// MaintainerConfig.PipelineRouted.
//
// SME-level events (SmeCreated/SmeUpdated/SmeDeleted) are also a no-op for
// registration lookups: mirror.Run is strictly single-threaded and in-order,
// so once a submodel's create/update commit has cleared the barrier, every
// later SME-level event on that submodel is guaranteed to see the
// already-applied registrations in Index. But when Cache is set and
// Perspective is PerspectiveObservable, an SME-level event can still be
// translated via translateObservable's relChangeBelow case, which reads
// Cache instead of Index — and Cache is fed by the Maintainer from its own,
// independent whole-document stream (Maintainer.applyCache), on the same
// commit sequence as Index but not otherwise synchronized with this
// Pipeline's stream. Without gating those events too, relChangeBelow could
// read a Cache entry one or more commits behind the event actually being
// routed and hand out a stale observed-subtree payload with no way to tell
// it apart from a fresh one. So in that configuration every SME-level event
// is gated on Barrier as well, not just SmCreated/SmUpdated.
//
// For AAS and ConceptDescription events the accepted race (a new
// AAS/ConceptDescription-observing registration landing concurrently with an
// event streaming by) is out of scope — the same class of tradeoff already
// accepted for SmDeleted.
//
// A nil Barrier is also a no-op — the router behaves exactly as it did
// before this field existed.
func (r *BasicEventElementRouter) Await(ctx context.Context, ev event.Event, commitID string) error {
	r.setup()
	return r.gate.await(ctx, ev, commitID)
}

// ConfirmRouted implements mirror.RoutedConfirmer: it forwards commitID to
// Routed so the route index Maintainer's deferred delete removal (which
// awaits the same Watermark) is released once this pipeline has finished
// processing the commit. A nil Routed is a no-op.
func (r *BasicEventElementRouter) ConfirmRouted(commitID string) {
	r.setup()
	r.gate.confirmRouted(commitID)
}

// DroppedAfterBarrierCount returns the number of zero-match SmCreated/
// SmUpdated events observed after the barrier was satisfied (or no barrier
// was configured) — the signature of a registration gap. For tests and ops
// polling only.
func (r *BasicEventElementRouter) DroppedAfterBarrierCount() int64 {
	return atomic.LoadInt64(&r.droppedAfterBarrier)
}

// BarrierTimeoutCount returns the number of Await calls that gave up on
// Barrier.Await before it was satisfied. For tests and ops polling only.
func (r *BasicEventElementRouter) BarrierTimeoutCount() int64 {
	return r.gate.timeoutCount()
}

// EvictSubmodelSnapshot drops the SME-expansion snapshot of submodelID, if
// any. It is the target of Index.SetOnSubmodelEmptied: once a submodel's
// last BasicEventElement registration disappears, its snapshot must not
// linger. Safe to call from the Maintainer's goroutine.
func (r *BasicEventElementRouter) EvictSubmodelSnapshot(submodelID string) {
	r.snapshots.evict(submodelID)
}

// routeToDestinations looks up registrations matching the submodel event and
// dispatches to the configured perspective's emit stage. changePath is the
// event's path within the submodel ("" for submodel-level events).
// barrierTimedOut is the outcome of the Await call mirror.Run made for this
// commit before Route (always false for the per-element calls trySMEExpansion
// makes, since only the original SmCreated/SmUpdated event is ever gated on
// the barrier). The returned events carry their ordering keys and are still
// unordered — the caller sorts the complete fan-out of one DB event via
// finishRouted.
func (r *BasicEventElementRouter) routeToDestinations(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, barrierTimedOut bool, log *slog.Logger) []routedEvent {
	var regs []scanner.DiscoveredEventElement
	if changePath == "" {
		regs = r.Index.LookupSubmodel(submodelID)
	} else {
		regs = r.Index.Lookup(submodelID, changePath)
	}
	if len(regs) == 0 {
		// A create/update with zero matches is only the bug signature this
		// fix targets when the submodel document itself declares at least
		// one BasicEventElement — i.e. the Maintainer's scan/Apply SHOULD
		// have produced a registration for it. Most submodels in a real
		// deployment carry no BasicEventElement at all, so an SmUpdated with
		// no BEE in the document is ordinary unsubscribed traffic, not a
		// gap: without this check every unsubscribed submodel's updates
		// would Warn on every change, exactly the flood this split exists
		// to avoid.
		// Short-circuit on type first: DiscoverFromSubmodel walks the whole
		// element tree, so it must not run for every zero-match event on this
		// high-frequency path — only a create/update can be this fix's bug
		// signature to begin with (an SME-level or SmDeleted event never is),
		// and most zero-match events are ordinary unsubscribed SME/submodel
		// traffic. declaresBEE deliberately re-derives from the document
		// itself rather than consulting the Index: the whole point of this
		// check is to catch the Index having *missed* a registration the
		// document declares, so it must not use the Index as its own oracle.
		isCreateOrUpdate := (sme.Type == event.SmCreated || sme.Type == event.SmUpdated) &&
			sme.Submodel != nil && len(DiscoverFromSubmodel(sme.Submodel)) > 0
		switch {
		case isCreateOrUpdate && barrierTimedOut:
			// Already warned about in Await (reason=barrier_timeout); do not
			// double-log the same drop under a second reason.
			log.DebugContext(ctx, "route: no subscription, dropping submodel event",
				"submodel_id", submodelID, "change_type", sme.ChangeType(), "observed_path", changePath, "reason", "barrier_timeout")
		case isCreateOrUpdate:
			// The barrier was satisfied (or no barrier configured), the
			// submodel document declares a BasicEventElement, and the index
			// still has no registration for it — the bug signature this fix
			// targets: a real gap, a misconfiguration, or (if no Barrier is
			// configured) the race this fix closes.
			atomic.AddInt64(&r.droppedAfterBarrier, 1)
			log.WarnContext(ctx, "route: no subscription found for create/update after barrier, possible registration gap",
				"submodel_id", submodelID, "change_type", sme.ChangeType(), "observed_path", changePath, "reason", "registration_missing_after_barrier")
		default:
			// Ordinary unsubscribed SME/submodel traffic — the whole
			// unsubscribed stream passes through here, high frequency by
			// design.
			log.DebugContext(ctx, "route: no subscription, dropping submodel event",
				"submodel_id", submodelID, "change_type", sme.ChangeType(), "observed_path", changePath, "reason", "no_subscription")
		}
		return nil
	}
	log.DebugContext(ctx, "route: matched submodel event",
		"submodel_id", submodelID, "registrations", len(regs), "observed_path", changePath)

	if r.Perspective == PerspectiveObservable {
		return r.disp.observable(ctx, sme, submodelID, changePath, regs, log)
	}
	kind := changeKindOf(sme.Type)
	return r.disp.change(ctx, sme, submodelID, regs, log, kind, kind, sme.ElementIDShortPath)
}

// trySMEExpansion routes the per-element events the snapshot differ derives
// from the SmUpdated sme (differ.go). It returns the routed fan-out (nil when
// no derived event matched a registration) and the snapshot the differ
// compared against, for the caller to store. A nil snapshot means there was
// nothing to expand: no snapshot to diff against, or no element changed.
func (r *BasicEventElementRouter) trySMEExpansion(ctx context.Context, sme *event.SubmodelEvent, submodelID string, log *slog.Logger) ([]routedEvent, *submodelSnapshot) {
	elementEvents, curr := r.snapshots.expand(sme, submodelID)
	if len(elementEvents) == 0 {
		return nil, nil
	}
	changed := make([]string, len(elementEvents))
	for i, e := range elementEvents {
		changed[i] = e.ElementIDShortPath
	}
	log.DebugContext(ctx, "route: sme expansion detected changed elements",
		"submodel_id", submodelID, "changed", changed)

	var out []routedEvent
	for _, e := range elementEvents {
		out = append(out, r.routeToDestinations(ctx, e, submodelID, e.ElementIDShortPath, false, log)...)
	}
	return out, curr
}

// Compile-time assertion that BasicEventElementRouter satisfies mirror.Router.
var _ mirror.Router = (*BasicEventElementRouter)(nil)

// Compile-time assertion that BasicEventElementRouter also satisfies
// mirror.EventBarrier, closing the create/update direction of the
// Maintainer/Pipeline race.
var _ mirror.EventBarrier = (*BasicEventElementRouter)(nil)

// Compile-time assertion that BasicEventElementRouter also satisfies
// mirror.RoutedConfirmer, closing the delete direction of the
// Maintainer/Pipeline race.
var _ mirror.RoutedConfirmer = (*BasicEventElementRouter)(nil)
