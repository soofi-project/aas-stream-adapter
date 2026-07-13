package route

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// BasicEventElementRouter is the routing policy of the bridge (cmd/bridge):
// an observed change is published only if a BasicEventElement in the Index
// subscribes to it, and each match is addressed at the destination the
// subscribing element declares (messageTopic / messageBroker).
//
// Only Submodel events are routable — BasicEventElement subscriptions refer to
// submodels (or elements within them), so AAS and ConceptDescription events
// are always dropped.
//
// Matching uses the event's element path when available (element-granular,
// #100): an SME-level event carrying ElementIDShortPath is matched via
// Index.Lookup with ancestor- and descendant-path expansion (#104) — an event
// at container granularity also reaches registrations observing deeper paths
// below it, delivered at the event's native granularity. A submodel-level
// event (empty path) falls back to Index.LookupSubmodel so registrations with
// a non-empty observed path are not silently dropped.
//
// For SmUpdated events carrying a full submodel, the router attempts
// cache-based SME expansion (#100): it diffs the current submodel elements
// against the last-known version for that submodel ID and emits per-element
// SmeUpdated events instead of a single SmUpdated. The cache is populated on
// SmCreated / SmUpdated and evicted on SmDeleted.
type BasicEventElementRouter struct {
	// Index is the routing table of BasicEventElement registrations. Required.
	Index *Index
	// Log receives drop/diagnostic messages. Defaults to slog.Default().
	Log *slog.Logger

	// Perspective selects what is delivered per matched registration (#115):
	// PerspectiveChange (zero value "" behaves the same) delivers the event at
	// its native granularity, PerspectiveObservable translates it into the
	// registered observable's lifecycle. See perspective.go.
	Perspective Perspective

	// warnedBrokers gates the unmapped-messageBroker warning to once per
	// distinct reference, so a hot submodel does not flood the log.
	warnedBrokers sync.Map

	// submodelCache stores the last-known JSON-serialised submodel elements
	// per submodel ID for change detection (SME expansion, #100). Only
	// submodels with at least one registration in the Index are cached
	// (#117); wire Index.SetOnSubmodelEmptied to EvictSubmodelSnapshot so a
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
// (#116, see ordering.go). A non-empty messageBroker
// reference cannot be mapped to a sink yet (there is exactly one configured
// sink); it is surfaced as a warning and the event is published to the default
// sink rather than dropped.
//
// For SmUpdated events carrying a full submodel, Route tries cache-based SME
// expansion (#100): it diffs the current submodel elements against the
// last-known state and emits per-element SmeUpdated instead of the collapsed
// SmUpdated. On cache miss (first event after restart or SmCreated before
// SmUpdated) it falls back to the original submodel-granular routing.
func (r *BasicEventElementRouter) Route(ctx context.Context, ev event.Event) ([]mirror.RoutedEvent, error) {
	log := r.Log
	if log == nil {
		log = slog.Default()
	}

	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil {
		log.DebugContext(ctx, "route: dropping non-submodel event",
			"event_type", fmt.Sprintf("%T", ev))
		return nil, nil
	}

	submodelID := sme.SubmodelID
	if submodelID == "" && sme.Submodel != nil {
		submodelID = sme.Submodel.ID()
	}
	if submodelID == "" {
		log.WarnContext(ctx, "route: dropping submodel event without submodel id",
			"change_type", sme.ChangeType())
		return nil, nil
	}

	// For SmUpdated: try cache-based SME expansion BEFORE updating the cache,
	// so the old snapshot is still available for diffing.
	if sme.Type == event.SmUpdated && sme.Submodel != nil {
		if expanded := r.trySMEExpansion(ctx, sme, submodelID, log); expanded != nil {
			r.maintainCache(sme, submodelID)
			return finishRouted(expanded), nil
		}
	}

	// Maintain the element-diff cache (store for Created/Updated, evict for
	// Deleted). For SmUpdated this also updates the cache after the expansion
	// attempt failed or was not applicable.
	r.maintainCache(sme, submodelID)

	// Fallback: submodel-granular routing.
	return finishRouted(r.routeToDestinations(ctx, sme, submodelID, sme.ElementIDShortPath, log)), nil
}

// routeToDestinations looks up registrations matching the submodel event and
// dispatches to the configured perspective's emit stage. changePath is the
// event's path within the submodel ("" for submodel-level events). The
// returned events carry their ordering keys and are still unordered — the
// caller sorts the complete fan-out of one DB event via finishRouted (#116).
func (r *BasicEventElementRouter) routeToDestinations(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, log *slog.Logger) []routedEvent {
	var regs []scanner.DiscoveredEventElement
	if changePath == "" {
		regs = r.Index.LookupSubmodel(submodelID)
	} else {
		regs = r.Index.Lookup(submodelID, changePath)
	}
	if len(regs) == 0 {
		log.DebugContext(ctx, "route: no subscription, dropping submodel event",
			"submodel_id", submodelID, "change_type", sme.ChangeType(), "observed_path", changePath)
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
// (final emission order is applied later by sortRoutedEvents, #116).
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
// identity), while duplicate registrations of the same BEE collapse.
// Registrations whose BEE path is unknown share the empty identity and
// collapse per destination, with `source` omitted.
func (r *BasicEventElementRouter) emitChange(ctx context.Context, sme *event.SubmodelEvent, submodelID string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	type changeKey struct{ topic, broker, beePath string }
	seen := make(map[changeKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		k := changeKey{topic: reg.MessageTopic, broker: reg.MessageBroker, beePath: reg.EventElementIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		r.warnUnmappedBroker(ctx, k.broker, submodelID, log)

		ev := sme
		if src := sourceReference(reg); src != nil {
			// Per-registration shallow copy: the shared event must not be
			// mutated across destinations.
			cp := *sme
			cp.SourceReference = src
			ev = &cp
		}
		out = append(out, routedEvent{
			RoutedEvent:  mirror.RoutedEvent{Event: ev, Topic: k.topic, BrokerRef: k.broker},
			kind:         changeKindOf(sme.Type),
			path:         sme.ElementIDShortPath,
			observedPath: reg.ObservedIDShortPath,
		})
	}
	return out
}

// emitObservable translates the event into the registered observable's
// lifecycle (perspective.go), once per (observable, destination). When several
// BEEs observe the same observable towards the same destination, the first in
// sort order wins for `source`. Translations yielding no event (matrix cases 8
// and 12) are skipped.
func (r *BasicEventElementRouter) emitObservable(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	// Every registration matched the same submodel, so (observed path,
	// destination) identifies the observable; no submodel ID needed in the key.
	type observableKey struct{ topic, broker, observedPath string }
	seen := make(map[observableKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		k := observableKey{topic: reg.MessageTopic, broker: reg.MessageBroker, observedPath: reg.ObservedIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}

		translated := translateObservable(sme, submodelID, changePath, reg)
		if translated == nil {
			continue
		}
		translated.SourceReference = sourceReference(reg)
		r.warnUnmappedBroker(ctx, k.broker, submodelID, log)
		out = append(out, routedEvent{
			RoutedEvent:  mirror.RoutedEvent{Event: translated, Topic: k.topic, BrokerRef: k.broker},
			kind:         changeKindOf(translated.Type),
			path:         reg.ObservedIDShortPath,
			observedPath: reg.ObservedIDShortPath,
		})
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
// observable perspective's "a real deletion is never lost" contract, #115).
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

// EvictSubmodelSnapshot drops the cached snapshot of submodelID, if any. It
// is the target of Index.SetOnSubmodelEmptied: once a submodel's last
// BasicEventElement registration disappears, its snapshot must not linger
// (#117).
func (r *BasicEventElementRouter) EvictSubmodelSnapshot(submodelID string) {
	r.submodelCacheMu.Lock()
	delete(r.submodelCache, submodelID)
	r.submodelCacheMu.Unlock()
}

// maintainCache updates the element-diff cache based on the event type:
//   - SmCreated / SmUpdated with a full submodel → store snapshot
//   - SmDeleted → evict
//   - SME-level events → patch the cached element (sources may emit them
//     natively, e.g. the MongoDB pre-image expansion #86 and the PostgreSQL
//     WAL adapter; without patching, a later SmUpdated would be diffed
//     against a stale snapshot and re-report those element changes)
//
// Only submodels with at least one registration in the Index are cached
// (#117): unsubscribed submodels never route anything, so caching them would
// only grow the cache with the whole active stream. A snapshot found for a
// meanwhile-unsubscribed submodel is evicted (safety net alongside the
// Index's OnSubmodelEmptied hook).
func (r *BasicEventElementRouter) maintainCache(sme *event.SubmodelEvent, submodelID string) {
	if !r.Index.HasSubmodel(submodelID) {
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
		r.submodelCacheMu.Lock()
		if r.submodelCache == nil {
			r.submodelCache = make(map[string]*submodelSnapshot)
		}
		r.submodelCache[submodelID] = snap
		r.submodelCacheMu.Unlock()

	case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		r.patchCachedElement(sme, submodelID)
	}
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
	if strings.ContainsAny(path, "./") {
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
// It returns RoutedEvents for SME events of the changed elements, or nil if
// expansion is not possible (no cache entry, no changes detected).
func (r *BasicEventElementRouter) trySMEExpansion(ctx context.Context, sme *event.SubmodelEvent, submodelID string, log *slog.Logger) []routedEvent {
	r.submodelCacheMu.RLock()
	prev, ok := r.submodelCache[submodelID]
	r.submodelCacheMu.RUnlock()
	if !ok {
		return nil
	}

	curr, err := snapshotFromSubmodel(sme.Submodel)
	if err != nil {
		return nil
	}

	changed := prev.changedIDs(curr)
	if len(changed) == 0 {
		return nil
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
		}
		routed := r.routeToDestinations(ctx, smEvent, submodelID, idShort, log)
		out = append(out, routed...)
	}
	return out
}

// Compile-time assertion that BasicEventElementRouter satisfies mirror.Router.
var _ mirror.Router = (*BasicEventElementRouter)(nil)
