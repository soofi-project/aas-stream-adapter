package route

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
	"github.com/soofi-project/aas-stream-adapter/internal/smdiff"
)

// BasicEventElementRouter is the routing policy of the bridge's submodel
// pipeline (cmd/bridge): an observed submodel change is published only if a
// BasicEventElement in the Index subscribes to it, and each match is
// addressed at the destination the subscribing element declares
// (messageTopic / messageBroker). AAS and ConceptDescription events have
// their own routers (AasRouter, ConceptDescriptionRouter); this one drops
// them.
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
	// BarrierTimeout bounds how long Await blocks on Barrier. Then an event
	// whose commit may change registrations fails with ErrBarrierTimeout, and
	// every other event proceeds (logged as a barrier_timeout warning), see
	// commitGate.await. Zero uses defaultBarrierTimeout.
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
	// IRIs, the defaults) reports only that kind of change; every other
	// BEE reports all changes. Zero loads the vocabulary from the environment
	// (event.LoadChangeTypeSemantics), as the publishers do.
	ChangeTypes event.ChangeTypeSemantics

	// KnownBroker reports whether a configured sink is mapped to a
	// messageBroker reference key (aasref.ReferenceKey). A registration whose
	// non-empty broker is not known is reported once and published to the
	// default sink. nil knows no broker: the single-sink mode, which reports
	// every non-empty broker.
	KnownBroker func(brokerKey string) bool

	// ValidTopic reports why the sink a messageBroker reference key selects
	// cannot publish on a messageTopic, or nil when it can. A registration
	// whose non-empty topic fails is skipped with a warning per
	// BasicEventElement and broker, repeated only when its topic changes.
	// nil checks nothing.
	ValidTopic func(brokerKey, topic string) error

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
	// (gate.go). It belongs to this router's pipeline alone, so a submodel
	// router must not be shared between pipelines; routers may share the
	// Index.
	gate commitGate
	// snapshots is the memory behind SME expansion (differ.go), fed from
	// this pipeline's own stream. Only observed submodels are kept; wire
	// Index.SetOnTargetUnobserved to EvictSubmodelSnapshot so a submodel no
	// registration observes any more is evicted.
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
		r.log = routerLogger(r.Log)
		r.disp.vocab = vocabularyFor(r.ChangeTypes)
		r.disp.knownBroker = r.KnownBroker
		r.disp.validTopic = r.ValidTopic
		r.gate.applied = r.Barrier
		r.gate.timeout = r.BarrierTimeout
		r.gate.routed = r.Routed
		r.gate.holdElementEvents = r.Perspective == PerspectiveObservable
		r.gate.log = r.log
	})
}

// Route implements mirror.Router. Every matched BasicEventElement yields one
// outgoing event per destination (messageTopic, messageBroker); duplicate
// registrations of the same BEE collapse (dispatch.go). The fan-out of one DB
// event is emitted in hierarchical lifecycle order
// (see ordering.go). A non-empty messageBroker reference that KnownBroker
// does not know is surfaced as a warning and the event is published to the
// default sink rather than dropped.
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
	// leaks into some later, unrelated Route call.
	barrierTimedOut := r.gate.consumeTimedOut()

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
		if x, routed := r.trySMEExpansion(ctx, sme, submodelID, log); x != nil {
			// The diff found changed elements: they are the change, so
			// exactly their events go out, none at all when no registration
			// observes them. Falling back to submodel-level routing here
			// would hand an SmUpdated to observers of elements that did not
			// change. x.curr is the snapshot expand diffed with; storing it
			// saves observe a second full JSON-marshal of every element.
			// Like observe, it is kept only while the submodel is observed:
			// a snapshot left behind by a missed eviction is dropped here
			// rather than renewed with every update. The check races the
			// Maintainer as observe's does (differ.go): a snapshot stored
			// just after an unregistration is dropped on the next event, and
			// one evicted just before a registration only costs the next
			// update its expansion (submodel-level routing instead).
			if r.Index.IsObservedSubmodel(submodelID) {
				r.snapshots.store(submodelID, x.curr)
			} else {
				r.snapshots.evict(submodelID)
			}
			out := finishRouted(routed)
			if x.restChanged {
				// The submodel also changed outside its elements (its
				// description, semanticId, qualifiers, ...): that part of
				// the change is the SmUpdated itself. It goes out after the
				// element events, which is the order the MongoDB pre-image
				// diff emits the same change in, and only to the observers
				// of the whole submodel: the diff shows that no element
				// changed with it, just as a container's own update reaches
				// no observer below it (LookupChange). It is a stream item's
				// own event, so it carries the item's barrier outcome.
				out = append(out, finishRouted(r.routeSubmodelOwnUpdate(ctx, sme, submodelID, barrierTimedOut, log))...)
			}
			return out, nil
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

// Await implements mirror.EventBarrier: it blocks SmCreated/SmUpdated events,
// and element events as described below, on Barrier having applied the same
// commit, closing the create/update
// direction of the Maintainer/Pipeline race. SmDeleted is a no-op — that
// direction is closed on the Maintainer side instead, see
// MaintainerConfig.PipelineRouted, and by routing a delete from its prior
// image (deleteRegistrations).
//
// SME-level events (SmeCreated/SmeUpdated/SmeDeleted) are held in the
// observable perspective always, in the change perspective when the item's
// commit changes registrations (it.ChangesRegistrations). A BasicEventElement
// written into an existing submodel arrives here as an element event, while
// the Maintainer learns of it from its own whole-submodel stream; an element
// event routed before the Maintainer applied that commit (or an earlier one)
// would miss the new registration and be dropped silently. Holding the marked
// commit's element events closes that gap, and ordinary element writes never
// wait (see commitGate.gates). A timeout fails with ErrBarrierTimeout for a
// commit that may change registrations, so mirror.Run stops and the restart
// replays it against a fresh scan, and lets every other event proceed (see
// commitGate.await). The observable's state itself never depends
// on the Maintainer: it comes from the event's own post-image
// (translateObservable).
//
// For AAS and ConceptDescription events the accepted race (a new
// AAS/ConceptDescription-observing registration landing concurrently with an
// event streaming by) is out of scope — the same class of tradeoff already
// accepted for SmDeleted.
//
// A nil Barrier is also a no-op — the router behaves exactly as it did
// before this field existed.
func (r *BasicEventElementRouter) Await(ctx context.Context, it mirror.StreamItem) error {
	r.setup()
	return r.gate.await(ctx, it.Event, it.CommitID, it.ChangesRegistrations, it.MoreInCommit)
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
// SmUpdated events, observed after the barrier was satisfied (or no barrier
// was configured), whose own document declares an active BasicEventElement
// the index should hold for that submodel or cannot file at all (see
// declaresMissedRegistration) — the signature of a registration gap or a
// misconfigured BEE. For tests and ops polling only.
func (r *BasicEventElementRouter) DroppedAfterBarrierCount() int64 {
	return atomic.LoadInt64(&r.droppedAfterBarrier)
}

// BarrierTimeoutCount returns the number of Await calls that gave up on
// Barrier.Await before it was satisfied. For tests and ops polling only.
func (r *BasicEventElementRouter) BarrierTimeoutCount() int64 {
	return r.gate.timeoutCount()
}

// EvictSubmodelSnapshot drops the SME-expansion snapshot of submodelID, if
// any. It is the target of Index.SetOnTargetUnobserved: once no
// BasicEventElement registration observes the submodel any more, its
// snapshot must not linger. Safe to call from the Maintainer's goroutine.
func (r *BasicEventElementRouter) EvictSubmodelSnapshot(submodelID string) {
	r.snapshots.evict(submodelID)
}

// routeToDestinations looks up registrations matching the submodel event and
// dispatches to the configured perspective's emit stage. changePath is the
// event's path within the submodel ("" for submodel-level events).
// barrierTimedOut is the outcome of the Await call mirror.Run made for this
// commit before Route (always false for the per-element calls trySMEExpansion
// makes: the events it derives are not stream items of their own, so they
// never pass through Await). The returned events carry their ordering keys
// and are still unordered — the caller sorts the complete fan-out of one DB
// event via finishRouted.
func (r *BasicEventElementRouter) routeToDestinations(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, barrierTimedOut bool, log *slog.Logger) []routedEvent {
	var regs []scanner.DiscoveredEventElement
	switch {
	case changePath != "":
		regs = r.Index.LookupChange(submodelID, changePath, reachesDescendants(sme))
	case sme.Type == event.SmDeleted:
		regs = r.deleteRegistrations(sme, submodelID)
	default:
		regs = r.Index.LookupSubmodel(submodelID)
	}
	if len(regs) == 0 {
		r.dropUnmatched(ctx, sme, submodelID, changePath, barrierTimedOut, false, log)
		return nil
	}
	return r.dispatchMatched(ctx, sme, submodelID, changePath, regs, log)
}

// dropUnmatched logs, and counts where it is a registration gap, a submodel
// event that matched no registration. With wholeSubmodelOnly set the event
// could only have matched observers of the whole submodel (the submodel's
// own update, routeSubmodelOwnUpdate), so only a declared BasicEventElement
// observing the whole submodel makes the drop a gap.
func (r *BasicEventElementRouter) dropUnmatched(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, barrierTimedOut, wholeSubmodelOnly bool, log *slog.Logger) {
	// A create/update with zero matches is a registration gap when its
	// own document declares a BasicEventElement the index should hold
	// for this very submodel, and a misconfiguration when the document
	// declares one the index cannot file at all (declaresMissedRegistration).
	// Most submodels carry no such BEE, so their updates are ordinary
	// unsubscribed traffic: without this check every unsubscribed
	// submodel's updates would Warn on every change. A BEE that observes
	// another submodel, an AAS or a ConceptDescription is filed under
	// that target, so it never matches here and is no gap either.
	//
	// The check re-derives from the event's own document rather than
	// consulting the Index, since it is meant to catch the Index having
	// *missed* a registration. That limits what it can see: only a
	// create/update that carries the submodel. A missed registration
	// observing this submodel from another one, or a held element event
	// that finds no registration, is not counted. Short-circuit on type
	// first: DiscoverFromSubmodel walks the whole element tree, so it must
	// not run for every zero-match event on this high-frequency path.
	isCreateOrUpdate := (sme.Type == event.SmCreated || sme.Type == event.SmUpdated) &&
		sme.Submodel != nil &&
		slices.ContainsFunc(DiscoverFromSubmodel(sme.Submodel), func(d scanner.DiscoveredEventElement) bool {
			// A misconfigured BEE (no observed kind) has no path to judge
			// by and is always surfaced.
			return declaresMissedRegistration(d, submodelID) &&
				(!wholeSubmodelOnly || d.ObservedKind == "" || d.ObservedIDShortPath == "")
		})
	switch {
	case isCreateOrUpdate && barrierTimedOut:
		// Already warned about in Await (reason=barrier_timeout); do not
		// double-log the same drop under a second reason. Not reached
		// a create or update declaring an active BEE fails
		// in Await instead of proceeding. Kept so a later change to that
		// rule cannot double-log.
		log.DebugContext(ctx, "route: no subscription, dropping submodel event",
			"submodel_id", submodelID, "change_type", sme.ChangeType(), "observed_path", changePath, "reason", "barrier_timeout")
	case isCreateOrUpdate:
		// The barrier was satisfied (or no barrier configured), the
		// submodel document declares a BasicEventElement for itself, and
		// the index still has no registration for it: a real gap, a BEE
		// whose observed reference the index cannot file, or (if no
		// Barrier is configured) the race the barrier closes.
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
}

// dispatchMatched hands the registrations a submodel event matched to the
// configured perspective's emit stage.
func (r *BasicEventElementRouter) dispatchMatched(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	log.DebugContext(ctx, "route: matched submodel event",
		"submodel_id", submodelID, "registrations", len(regs), "observed_path", changePath)

	if r.Perspective == PerspectiveObservable {
		return r.disp.observable(ctx, sme, submodelID, changePath, regs, log)
	}
	kind := changeKindOf(sme.Type)
	return r.disp.change(ctx, sme, submodelID, regs, log, kind, kind, sme.ElementIDShortPath)
}

// routeSubmodelOwnUpdate routes an SmUpdated that the SME expansion showed to
// change only the submodel's own attributes, not its elements, to the
// registrations observing the whole submodel. A submodel that declares only
// element observers rightly routes such an update nowhere, so the
// registration-gap check counts only a declared whole-submodel observer.
func (r *BasicEventElementRouter) routeSubmodelOwnUpdate(ctx context.Context, sme *event.SubmodelEvent, submodelID string, barrierTimedOut bool, log *slog.Logger) []routedEvent {
	regs := r.Index.LookupChange(submodelID, "", false)
	if len(regs) == 0 {
		r.dropUnmatched(ctx, sme, submodelID, "", barrierTimedOut, true, log)
		return nil
	}
	return r.dispatchMatched(ctx, sme, submodelID, "", regs, log)
}

// reachesDescendants reports whether an element change at sme's path also
// concerns observers below that path (LookupChange): a created or deleted
// element takes its children with it, and an updated atomic element (a
// list, see smdiff.Descends) changed inside. An updated collection or entity
// changed only its own attributes, because the sources report a changed
// child at the child. An update whose element type is unknown counts as
// reaching them, so a change is never lost for want of a type.
func reachesDescendants(sme *event.SubmodelEvent) bool {
	if changeKindOf(sme.Type) != kindUpdated {
		return true
	}
	keyType := sme.ElementKeyType
	if sme.Element != nil {
		keyType = aasref.ElementKeyType(sme.Element)
	}
	if keyType == "" {
		return true
	}
	return !smdiff.Descends(keyType)
}

// deleteRegistrations returns the registrations a whole-submodel delete of
// submodelID is routed to. With a prior image (deletedPriorImage), the
// BasicEventElements inside the deleted submodel that observe it come from
// the image, filtered as the index files them, and the index contributes
// only registrations whose BasicEventElement lives in another submodel. The
// Maintainer removes the deleted submodel's own registrations from the index,
// at the latest when its delete barrier times out, so the index alone may
// have lost them by now, or may still hold an older version of one with
// another topic. Replacing rather than uniting keeps the delete from going to
// such an outdated destination. Without an image the index is all there is.
func (r *BasicEventElementRouter) deleteRegistrations(sme *event.SubmodelEvent, submodelID string) []scanner.DiscoveredEventElement {
	regs := r.Index.LookupSubmodel(submodelID)
	prior := deletedPriorImage(sme)
	if prior == nil {
		return regs
	}
	out := regs[:0]
	for _, d := range regs {
		if d.SubmodelID != submodelID {
			out = append(out, d)
		}
	}
	for _, d := range DiscoverFromSubmodel(prior) {
		if filedUnderObservedSubmodel(d) && d.ObservedTargetID == submodelID {
			out = append(out, d)
		}
	}
	return out
}

// deletedPriorImage is the submodel a SmDeleted removed, when the source
// attached it: PriorSubmodel (PostgreSQL), or else Submodel when it carries
// elements (the MongoDB pre-image). An id-only Submodel is no image. A
// submodel without elements declares no BasicEventElement either, so taking
// the index for it loses nothing. An element-less PriorSubmodel is an image:
// the index's own registrations of that submodel are then stale and dropped.
func deletedPriorImage(sme *event.SubmodelEvent) aastypes.ISubmodel {
	if sme.PriorSubmodel != nil {
		return sme.PriorSubmodel
	}
	if sme.Submodel != nil && len(sme.Submodel.SubmodelElements()) > 0 {
		return sme.Submodel
	}
	return nil
}

// declaresMissedRegistration reports whether d, a BasicEventElement declared
// in the document of submodelID, should have produced a registration for
// that submodel's events: it is active and either filed under submodelID
// itself, or its observed reference has no kind the index can file
// (malformed, or not starting with a Submodel, AAS or ConceptDescription
// key). The second case is a misconfiguration nothing else reports, so it
// is surfaced here, at the submodel that holds the BEE. An active BEE
// observing another submodel, an AAS or a ConceptDescription is filed under
// its target and never belongs to this submodel's events.
func declaresMissedRegistration(d scanner.DiscoveredEventElement, submodelID string) bool {
	if !d.Active() {
		return false
	}
	if d.ObservedKind == "" {
		return true
	}
	return filedUnderObservedSubmodel(d) && d.ObservedTargetID == submodelID
}

// trySMEExpansion routes the per-element events the snapshot differ derives
// from the SmUpdated sme (differ.go). It returns the expansion (nil when
// there was nothing to expand: no snapshot to diff against, or no element
// changed) and the routed fan-out of its element events (nil when none
// matched a registration). The SmUpdated a change outside the elements
// still needs is the caller's to route.
func (r *BasicEventElementRouter) trySMEExpansion(ctx context.Context, sme *event.SubmodelEvent, submodelID string, log *slog.Logger) (*expansion, []routedEvent) {
	// The prior state is used for observed submodels only: an unobserved
	// one routes nothing, so diffing it would only cost two full
	// jsonizations per update, and its SmUpdated must reach the
	// registration-gap check in routeToDestinations as it is.
	x := r.snapshots.expand(sme, submodelID, r.Index.IsObservedSubmodel(submodelID))
	if x == nil {
		return nil, nil
	}
	changed := make([]string, len(x.elements))
	for i, e := range x.elements {
		changed[i] = e.ElementIDShortPath
	}
	log.DebugContext(ctx, "route: sme expansion detected changed elements",
		"submodel_id", submodelID, "changed", changed, "rest_changed", x.restChanged)

	var out []routedEvent
	for _, e := range x.elements {
		out = append(out, r.routeToDestinations(ctx, e, submodelID, e.ElementIDShortPath, false, log)...)
	}
	return x, out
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
