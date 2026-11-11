package route

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// defaultBarrierTimeout bounds how long BasicEventElementRouter.Await blocks
// on the Barrier before giving up and letting the pipeline proceed, used
// when BarrierTimeout is zero.
const defaultBarrierTimeout = 5 * time.Second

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
// For SmUpdated events carrying a full submodel, the router attempts
// cache-based SME expansion: it diffs the current submodel elements
// against the last-known version for that submodel ID and emits per-element
// SmeUpdated events instead of a single SmUpdated. The cache is populated on
// SmCreated / SmUpdated and evicted on SmDeleted.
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
	vocabOnce   sync.Once
	vocab       changeTypeVocabulary

	// warnedBrokers gates the unmapped-messageBroker warning to once per
	// distinct reference, so a hot submodel does not flood the log.
	warnedBrokers sync.Map

	// barrierTimedOut carries the outcome of the immediately preceding Await
	// call into the following Route call, so routeToDestinations' zero-match
	// log can tell a barrier timeout (already warned about in Await) apart
	// from a real registration gap. Safe without extra synchronization
	// because mirror.Run calls Await then Route back-to-back for the same
	// item on its single pipeline goroutine — no other caller drives this
	// router's Await/Route. Each pipeline must use its own router instance
	// (sharing the same Index) so concurrent pipelines do not steal each
	// other's flag; see cmd/bridge wiring.
	barrierTimedOut atomic.Bool

	// droppedAfterBarrier counts zero-match SmCreated/SmUpdated events seen
	// after the barrier was satisfied (or no barrier configured) — the bug
	// signature this fix targets. barrierTimeouts counts Await calls that
	// gave up on Barrier.Await before it was satisfied. Both are exported via
	// accessor methods for tests/ops to poll.
	droppedAfterBarrier int64
	barrierTimeouts     int64

	// submodelCache stores the last-known JSON-serialised submodel elements
	// per submodel ID for change detection (SME expansion). Only
	// submodels with at least one registration in the Index are cached;
	// wire Index.SetOnSubmodelEmptied to EvictSubmodelSnapshot so a
	// submodel losing its last registration is evicted. The cache is lost on
	// restart, which causes the first updated event after restart to emit an
	// SmUpdated (no previous state to diff against) — harmless under
	// at-least-once delivery; the first update right after a new subscription
	// degrades the same way (nothing was cached while unsubscribed).
	submodelCache   map[string]*submodelSnapshot
	submodelCacheMu sync.RWMutex
}

// Route implements mirror.Router. Registrations with an identical destination
// (messageTopic, messageBroker) are deduplicated into a single outgoing event,
// and the fan-out of one DB event is emitted in hierarchical lifecycle order
// (see ordering.go). A non-empty messageBroker
// reference cannot be mapped to a sink yet (there is exactly one configured
// sink); it is surfaced as a warning and the event is published to the default
// sink rather than dropped.
//
// For SmUpdated events carrying a full submodel, Route tries cache-based SME
// expansion: it diffs the current submodel elements against the
// last-known state and emits per-element SmeUpdated instead of the collapsed
// SmUpdated. On cache miss (first event after restart or SmCreated before
// SmUpdated) it falls back to the original submodel-granular routing.
func (r *BasicEventElementRouter) Route(ctx context.Context, ev event.Event) ([]mirror.RoutedEvent, error) {
	log := r.Log
	if log == nil {
		log = slog.Default()
	}

	// Consume the outcome of the Await call mirror.Run made immediately
	// before this Route call (see EventBarrier), unconditionally, so it never
	// leaks into some later, unrelated Route call. The value is only threaded
	// into the submodel path; Await is a no-op for AAS and ConceptDescription
	// events, so it is drained here and discarded for them.
	barrierTimedOut := r.barrierTimedOut.Swap(false)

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

	// For SmUpdated: try cache-based SME expansion BEFORE updating the cache,
	// so the old snapshot is still available for diffing.
	if sme.Type == event.SmUpdated && sme.Submodel != nil {
		if expanded, curr := r.trySMEExpansion(ctx, sme, submodelID, log); expanded != nil {
			// curr is trySMEExpansion's own snapshotFromSubmodel(sme.Submodel)
			// result, computed to diff against the cache — reuse it here
			// instead of letting maintainCache recompute the identical
			// snapshot (a second full JSON-marshal of every element) a few
			// lines later for the same commit.
			r.storeSnapshot(submodelID, curr)
			return finishRouted(expanded), nil
		}
	}

	// Maintain the element-diff cache (store for Created/Updated, evict for
	// Deleted). For SmUpdated this also updates the cache after the expansion
	// attempt failed or was not applicable.
	r.maintainCache(sme, submodelID)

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
	if r.Barrier == nil {
		return nil
	}
	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil {
		return nil
	}
	gate := sme.Type == event.SmCreated || sme.Type == event.SmUpdated
	if !gate && r.Cache != nil && r.Perspective == PerspectiveObservable {
		gate = sme.Type == event.SmeCreated || sme.Type == event.SmeUpdated || sme.Type == event.SmeDeleted
	}
	if !gate {
		return nil
	}

	timeout := r.BarrierTimeout
	if timeout <= 0 {
		timeout = defaultBarrierTimeout
	}
	err := r.Barrier.Await(ctx, commitID, timeout)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrWatermarkTimeout) {
		atomic.AddInt64(&r.barrierTimeouts, 1)
		r.barrierTimedOut.Store(true)
		log := r.Log
		if log == nil {
			log = slog.Default()
		}
		log.WarnContext(ctx, "route: barrier wait timed out, proceeding without confirmed registrations/cache freshness",
			"submodel_id", submodelIDOf(sme), "commit_id", commitID, "reason", "barrier_timeout")
		return nil
	}
	// ctx cancellation: propagate so mirror.Run treats it as shutdown.
	return err
}

// ConfirmRouted implements mirror.RoutedConfirmer: it forwards commitID to
// Routed so the route index Maintainer's deferred delete removal (which
// awaits the same Watermark) is released once this pipeline has finished
// processing the commit. A nil Routed is a no-op.
func (r *BasicEventElementRouter) ConfirmRouted(commitID string) {
	if r.Routed != nil {
		r.Routed.Advance(commitID)
	}
}

// DroppedAfterBarrierCount returns the number of zero-match SmCreated/
// SmUpdated events observed after the barrier was satisfied (or no barrier
// was configured) — the bug signature this fix targets. For tests and ops
// polling only.
func (r *BasicEventElementRouter) DroppedAfterBarrierCount() int64 {
	return atomic.LoadInt64(&r.droppedAfterBarrier)
}

// BarrierTimeoutCount returns the number of Await calls that gave up on
// Barrier.Await before it was satisfied. For tests and ops polling only.
func (r *BasicEventElementRouter) BarrierTimeoutCount() int64 {
	return atomic.LoadInt64(&r.barrierTimeouts)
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

	sortRegistrations(regs)
	if r.Perspective == PerspectiveObservable {
		return r.emitObservable(ctx, sme, submodelID, changePath, regs, log)
	}
	return r.emitChange(ctx, sme, submodelID, regs, log)
}

// sortRegistrations orders registrations deterministically by destination and
// registration identity, so deduplication picks a stable winner across runs
// (final emission order is applied later by sortRoutedEvents).
func sortRegistrations(regs []scanner.DiscoveredEventElement) {
	sort.Slice(regs, func(i, j int) bool {
		a, b := regs[i], regs[j]
		if a.MessageTopic != b.MessageTopic {
			return a.MessageTopic < b.MessageTopic
		}
		if a.MessageBroker != b.MessageBroker {
			return a.MessageBroker < b.MessageBroker
		}
		if a.EventElementIDShortPath != b.EventElementIDShortPath {
			return a.EventElementIDShortPath < b.EventElementIDShortPath
		}
		return a.ObservedIDShortPath < b.ObservedIDShortPath
	})
}

// warnUnmappedBroker surfaces a non-empty messageBroker reference once per
// distinct reference: it cannot be mapped to a sink yet (there is exactly one
// configured sink), so the event goes to the default sink rather than being
// dropped.
func (r *BasicEventElementRouter) warnUnmappedBroker(ctx context.Context, broker, submodelID string, log *slog.Logger) {
	if broker == "" {
		return
	}
	if _, warned := r.warnedBrokers.LoadOrStore(broker, struct{}{}); !warned {
		log.WarnContext(ctx, "route: messageBroker reference not mapped to a sink, publishing to default sink",
			"message_broker", broker, "submodel_id", submodelID)
	}
}

// emitChange delivers the event at its native granularity, once per
// (BasicEventElement identity, destination): two distinct BEEs sharing a
// destination emit two events with distinct `source` (the DP's subscription
// identity), while duplicate registrations of the same BEE collapse. A BEE's
// identity is (containing SubmodelID, idShort path) — the path alone is not
// unique across submodels (template reuse). Registrations whose BEE path is
// unknown share the empty identity and collapse per destination, with
// `source` omitted.
func (r *BasicEventElementRouter) emitChange(ctx context.Context, sme *event.SubmodelEvent, submodelID string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	return r.emitToDestinations(ctx, submodelID, regs, log, changeKindOf(sme.Type), changeKindOf(sme.Type), sme.ElementIDShortPath,
		func(src, srcSem map[string]any) event.Event {
			if src == nil {
				return sme
			}
			// Per-registration shallow copy: the shared event must not be
			// mutated across destinations.
			cp := *sme
			cp.SourceReference = src
			cp.SourceSemanticID = srcSem
			return &cp
		})
}

// emitToDestinations is the dedup-and-copy core shared by emitChange,
// emitAasChange and emitConceptDescriptionChange: it delivers one event per
// (BasicEventElement identity, destination), where a BEE's identity is
// (containing SubmodelID, idShort path) — the path alone is not unique across
// submodels sharing a template — and duplicate registrations of the same BEE
// collapse. Registrations whose BEE path is unknown share the empty identity
// and collapse per destination. withSource is called once per surviving
// registration that admits the event's wire change kind (changeTypeVocabulary:
// a BEE whose semanticId names a change type reports only that kind) with
// sourceReference(reg) (nil when the BEE identity is
// unknown) and the BEE's own semanticId, and must return the event to emit:
// the original, unmodified event when src is nil, or a per-registration
// shallow copy with SourceReference and SourceSemanticID set otherwise (the
// shared event must never be mutated across destinations).
func (r *BasicEventElementRouter) emitToDestinations(
	ctx context.Context,
	containingID string,
	regs []scanner.DiscoveredEventElement,
	log *slog.Logger,
	kind changeKind,
	wire changeKind,
	elementIDShortPath string,
	withSource func(src, srcSem map[string]any) event.Event,
) []routedEvent {
	type changeKey struct{ topic, broker, beeSubmodelID, beePath string }
	seen := make(map[changeKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	vocab := r.vocabulary()
	for _, reg := range regs {
		// Filter before dedup, so a BEE restricted to another kind can never
		// claim the identity a matching duplicate would have used.
		if !vocab.admits(reg, wire) {
			continue
		}
		k := changeKey{topic: reg.MessageTopic, broker: reg.MessageBroker, beeSubmodelID: reg.SubmodelID, beePath: reg.EventElementIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		r.warnUnmappedBroker(ctx, k.broker, containingID, log)

		ev := withSource(sourceReference(reg), reg.SemanticID)
		out = append(out, newRoutedEvent(
			mirror.RoutedEvent{Event: ev, Topic: k.topic, BrokerRef: k.broker},
			kind, elementIDShortPath, reg.ObservedIDShortPath))
	}
	return out
}

// emitObservable translates the event into the registered observable's
// lifecycle (perspective.go), once per (observable, destination). When several
// BEEs observe the same observable towards the same destination, the first in
// sort order wins for `source`. Translations yielding no event (matrix cases 8
// and 12) are skipped, as is any registration whose ObservedKind is "",
// "AssetAdministrationShell", or "ConceptDescription" (unroutableObservedKind,
// perspective.go): the observable perspective has no lifecycle translation
// for those kinds, and they must not be allowed to occupy the whole-submodel
// dedup key and shadow a genuine ObservedKind == "Submodel" registration on
// the same (topic, broker).
func (r *BasicEventElementRouter) emitObservable(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	// Every registration matched the same submodel, so (observed path,
	// destination) identifies the observable; no submodel ID needed in the key.
	type observableKey struct{ topic, broker, observedPath string }
	seen := make(map[observableKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	vocab := r.vocabulary()
	for _, reg := range regs {
		if unroutableObservedKind(reg.ObservedKind) {
			continue
		}
		k := observableKey{topic: reg.MessageTopic, broker: reg.MessageBroker, observedPath: reg.ObservedIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}

		translated := translateObservable(sme, submodelID, changePath, reg, r.Cache)
		if translated == nil {
			continue
		}
		// Filter on the observable's translated lifecycle, not the raw change
		// (a child's delete is an update of the observed container), and
		// before claiming the dedup key: BEEs modelled per change type
		// (create/update/delete) on one observable and destination share that
		// key, and the one that matches must not lose it to one that does not.
		if !vocab.admits(reg, changeKindOf(translated.Type)) {
			continue
		}
		seen[k] = struct{}{}
		translated.SourceReference = sourceReference(reg)
		// sourceSemanticId describes the BEE that `source` names, so it only
		// travels with a known `source` -- the same rule emitChange follows.
		if translated.SourceReference != nil {
			translated.SourceSemanticID = reg.SemanticID
		}
		r.warnUnmappedBroker(ctx, k.broker, submodelID, log)
		out = append(out, newRoutedEvent(
			mirror.RoutedEvent{Event: translated, Topic: k.topic, BrokerRef: k.broker},
			changeKindOf(translated.Type), reg.ObservedIDShortPath, reg.ObservedIDShortPath))
	}
	return out
}

// submodelSnapshot stores the JSON-serialised submodel elements keyed by
// idShort, used for change detection in cache-based SME expansion.
type submodelSnapshot struct {
	elements map[string][]byte
}

// changedIDs returns the idShort values whose element differs between the
// cached snapshot and other, including elements removed in other (an observed
// element's removal must surface as a delete — dropping it would break the
// observable perspective's "a real deletion is never lost" contract).
// Comparison is by raw JSON bytes.
func (s *submodelSnapshot) changedIDs(other *submodelSnapshot) []string {
	var changed []string
	for id := range s.elements {
		if _, exists := other.elements[id]; !exists {
			changed = append(changed, id)
		}
	}
	for id, newBytes := range other.elements {
		oldBytes, exists := s.elements[id]
		if !exists || len(oldBytes) != len(newBytes) {
			changed = append(changed, id)
			continue
		}
		// Compare byte-by-byte. Inlined to avoid bytes.Equal overhead at scale.
		different := false
		for i := range oldBytes {
			if oldBytes[i] != newBytes[i] {
				different = true
				break
			}
		}
		if different {
			changed = append(changed, id)
		}
	}
	return changed
}

// snapshotFromSubmodel builds a submodelSnapshot from an ISubmodel by
// serialising each SubmodelElement to JSON via the SDK.
func snapshotFromSubmodel(sm aastypes.ISubmodel) (*submodelSnapshot, error) {
	elems := sm.SubmodelElements()
	snap := &submodelSnapshot{
		elements: make(map[string][]byte, len(elems)),
	}
	for _, el := range elems {
		id := el.IDShort()
		if id == nil || *id == "" {
			continue
		}
		m, err := jsonization.ToJsonable(el)
		if err != nil {
			return nil, fmt.Errorf("jsonize element %s: %w", *id, err)
		}
		data, err := json.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("marshal element %s: %w", *id, err)
		}
		snap.elements[*id] = data
	}
	return snap, nil
}

// element decodes the cached JSON of the element idShort back into an SDK
// element. Nil when the snapshot does not hold it or it no longer decodes.
func (s *submodelSnapshot) element(idShort string) aastypes.ISubmodelElement {
	data, ok := s.elements[idShort]
	if !ok {
		return nil
	}
	var m any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil
	}
	el, err := jsonization.SubmodelElementFromJsonable(m)
	if err != nil {
		return nil
	}
	return el
}

// EvictSubmodelSnapshot drops the cached snapshot of submodelID, if any. It
// is the target of Index.SetOnSubmodelEmptied: once a submodel's last
// BasicEventElement registration disappears, its snapshot must not linger.
func (r *BasicEventElementRouter) EvictSubmodelSnapshot(submodelID string) {
	r.submodelCacheMu.Lock()
	delete(r.submodelCache, submodelID)
	r.submodelCacheMu.Unlock()
}

// maintainCache updates the element-diff cache based on the event type:
//   - SmCreated / SmUpdated with a full submodel → store snapshot
//   - SmDeleted → evict
//   - SME-level events → patch the cached element (sources may emit them
//     natively, e.g. the MongoDB pre-image expansion and the PostgreSQL
//     WAL adapter; without patching, a later SmUpdated would be diffed
//     against a stale snapshot and re-report those element changes)
//
// Only submodels with at least one registration in the Index are cached:
// unsubscribed submodels never route anything, so caching them would
// only grow the cache with the whole active stream. A snapshot found for a
// meanwhile-unsubscribed submodel is evicted (safety net alongside the
// Index's OnSubmodelEmptied hook).
func (r *BasicEventElementRouter) maintainCache(sme *event.SubmodelEvent, submodelID string) {
	if !r.Index.IsObservedSubmodel(submodelID) {
		// Read-lock existence check first: the whole unmatched stream passes
		// through here, and it must not serialize on the write lock.
		r.submodelCacheMu.RLock()
		_, cached := r.submodelCache[submodelID]
		r.submodelCacheMu.RUnlock()
		if cached {
			r.EvictSubmodelSnapshot(submodelID)
		}
		return
	}
	// TOCTOU window: the maintainer may unregister the submodel (and fire the
	// eviction hook) between the HasSubmodel check above and the store below,
	// leaving a snapshot behind. The lazy eviction on this submodel's next
	// event repairs it; the snapshot holds the last-seen state, so a diff
	// against it after a re-subscription stays semantically correct.
	switch sme.Type {
	case event.SmDeleted:
		r.submodelCacheMu.Lock()
		delete(r.submodelCache, submodelID)
		r.submodelCacheMu.Unlock()

	case event.SmCreated, event.SmUpdated:
		if sme.Submodel == nil {
			return
		}
		snap, err := snapshotFromSubmodel(sme.Submodel)
		if err != nil {
			return
		}
		r.storeSnapshot(submodelID, snap)

	case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		r.patchCachedElement(sme, submodelID)
	}
}

// storeSnapshot installs snap as submodelID's cached element snapshot.
func (r *BasicEventElementRouter) storeSnapshot(submodelID string, snap *submodelSnapshot) {
	r.submodelCacheMu.Lock()
	if r.submodelCache == nil {
		r.submodelCache = make(map[string]*submodelSnapshot)
	}
	r.submodelCache[submodelID] = snap
	r.submodelCacheMu.Unlock()
}

// patchCachedElement keeps an existing snapshot in sync with a native SME
// event. The snapshot is keyed by top-level idShort, so a nested element path
// cannot be patched — the whole snapshot is evicted instead (the next
// SmUpdated then falls back to submodel-granular routing rather than diffing
// against stale state). A missing snapshot stays missing: the cache is only
// populated from full-submodel events.
func (r *BasicEventElementRouter) patchCachedElement(sme *event.SubmodelEvent, submodelID string) {
	path := sme.ElementIDShortPath
	if path == "" {
		return
	}
	r.submodelCacheMu.Lock()
	defer r.submodelCacheMu.Unlock()
	snap, ok := r.submodelCache[submodelID]
	if !ok {
		return
	}
	// "." and "/" mark a nested path; "[" marks an AASd-128
	// SubmodelElementList index (e.g. "SML_1[0]") — both cases are top-level
	// idShort keys the snapshot cannot address, not the keyed idShort itself.
	if strings.ContainsAny(path, "./[") {
		delete(r.submodelCache, submodelID)
		return
	}
	if sme.Type == event.SmeDeleted {
		delete(snap.elements, path)
		return
	}
	if sme.Element == nil {
		delete(r.submodelCache, submodelID)
		return
	}
	m, err := jsonization.ToJsonable(sme.Element)
	if err != nil {
		delete(r.submodelCache, submodelID)
		return
	}
	data, err := json.Marshal(m)
	if err != nil {
		delete(r.submodelCache, submodelID)
		return
	}
	snap.elements[path] = data
}

// trySMEExpansion attempts cache-based SME expansion for an SmUpdated event.
// It returns RoutedEvents for SME events of the changed elements (nil if
// expansion is not possible: no cache entry, no changes detected), plus the
// snapshot it diffed against the cache — the caller stores this back into the
// cache itself on success, rather than recomputing it via maintainCache.
func (r *BasicEventElementRouter) trySMEExpansion(ctx context.Context, sme *event.SubmodelEvent, submodelID string, log *slog.Logger) ([]routedEvent, *submodelSnapshot) {
	r.submodelCacheMu.RLock()
	prev, ok := r.submodelCache[submodelID]
	r.submodelCacheMu.RUnlock()
	if !ok {
		return nil, nil
	}

	curr, err := snapshotFromSubmodel(sme.Submodel)
	if err != nil {
		return nil, nil
	}

	changed := prev.changedIDs(curr)
	if len(changed) == 0 {
		return nil, nil
	}

	log.DebugContext(ctx, "route: sme expansion detected changed elements",
		"submodel_id", submodelID, "changed", changed)

	var out []routedEvent
	for _, idShort := range changed {
		smEvent := &event.SubmodelEvent{
			Type:               event.SmeUpdated,
			SubmodelID:         submodelID,
			ElementIDShortPath: idShort,
			Timestamp:          sme.Timestamp,
		}
		// Find the element in the current submodel for the payload. Absent
		// means the element was removed in this update: emit its deletion.
		for _, el := range sme.Submodel.SubmodelElements() {
			if el == nil {
				continue
			}
			if s := el.IDShort(); s != nil && *s == idShort {
				smEvent.Element = el
				break
			}
		}
		if smEvent.Element == nil {
			smEvent.Type = event.SmeDeleted
			// The cached snapshot is the deleted element's pre-image: it types
			// the reference key and supplies the semanticId.
			smEvent.PriorElement = prev.element(idShort)
		}
		routed := r.routeToDestinations(ctx, smEvent, submodelID, idShort, false, log)
		out = append(out, routed...)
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
