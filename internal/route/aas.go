package route

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// AasRouter is the routing policy of the bridge's AAS pipeline: an AAS change
// is published once per BasicEventElement observing that shell (ObservedKind
// "AssetAdministrationShell", IDTA Discussion Paper Sec. 5.3 — e.g. "notify
// on new submodel added"), addressed at the destination the element declares.
// Deduplication, the change-type restriction and the envelope follow the
// submodel router (dispatcher.change).
//
// It implements only mirror.Router: AAS events are never held for the route
// index Maintainer, and nothing waits for this pipeline. Each pipeline needs
// its own router instance; they may share the Index.
type AasRouter struct {
	// Index is the routing table of BasicEventElement registrations. Required.
	Index *Index
	// Log receives drop/diagnostic messages. Defaults to slog.Default().
	Log *slog.Logger
	// Perspective is the bridge's configured perspective. The observable
	// perspective has no AAS lifecycle translation yet and drops every AAS
	// event.
	Perspective Perspective
	// ChangeTypes is the adapter's change-type vocabulary; zero loads it from
	// the environment (see BasicEventElementRouter.ChangeTypes).
	ChangeTypes event.ChangeTypeSemantics
	// KnownBroker reports whether a configured sink is mapped to a
	// messageBroker reference key (see BasicEventElementRouter.KnownBroker).
	KnownBroker func(brokerKey string) bool
	// ValidTopic reports why a messageTopic cannot be published on the sink
	// its messageBroker selects (see BasicEventElementRouter.ValidTopic).
	ValidTopic func(brokerKey, topic string) error

	base entityRouterBase
}

// Route implements mirror.Router. Events other than AAS events are dropped.
func (r *AasRouter) Route(ctx context.Context, ev event.Event) ([]mirror.RoutedEvent, error) {
	r.base.setup(r.Log, r.ChangeTypes, r.KnownBroker, r.ValidTopic)
	aasEv, ok := ev.(*event.AasEvent)
	if !ok {
		r.base.log.DebugContext(ctx, "route: dropping event the AAS router does not route",
			"event_type", fmt.Sprintf("%T", ev))
		return nil, nil
	}
	if aasEv == nil {
		return nil, nil
	}
	return finishRouted(r.routeAasEvent(ctx, aasEv, r.base.log)), nil
}

var _ mirror.Router = (*AasRouter)(nil)

// routeAasEvent routes an AAS-level change event to the registrations
// observing that AAS (ObservedKind "AssetAdministrationShell", IDTA
// Discussion Paper Sec. 5.3 — e.g. "notify on new submodel added"). Only the
// change perspective supports AAS-level events: the observable perspective
// has no translation for AAS lifecycle yet, so they are dropped there.
func (r *AasRouter) routeAasEvent(ctx context.Context, aasEv *event.AasEvent, log *slog.Logger) []routedEvent {
	if r.Perspective == PerspectiveObservable {
		// The id makes the drop traceable per shell; nil-safe, since the
		// missing-AAS check comes after.
		var aasID string
		if aasEv.AAS != nil {
			aasID = aasEv.AAS.ID()
		}
		log.DebugContext(ctx, "route: dropping AAS event under observable perspective (not yet supported)",
			"aas_id", aasID, "change_type", aasEv.ChangeType())
		return nil
	}
	if aasEv.AAS == nil {
		log.WarnContext(ctx, "route: dropping AAS event without an AAS id", "change_type", aasEv.ChangeType())
		return nil
	}
	aasID := aasEv.AAS.ID()
	regs := r.Index.LookupAAS(aasID)
	if len(regs) == 0 {
		log.DebugContext(ctx, "route: no subscription, dropping AAS event", "aas_id", aasID, "change_type", aasEv.ChangeType())
		return nil
	}
	return r.emitAasChange(ctx, aasEv, aasID, regs, log)
}

// emitAasChange delivers the AAS event at its native granularity, once per
// (BasicEventElement identity, destination) — same dedup semantics as
// submodel events (dispatcher.change): two distinct BEEs observing the same AAS
// towards the same destination emit two events with distinct `source`,
// duplicate registrations of the same BEE collapse.
func (r *AasRouter) emitAasChange(ctx context.Context, aasEv *event.AasEvent, aasID string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	return r.base.disp.change(ctx, aasEv, aasID, regs, log, aasChangeKindOf(aasEv.Type), aasWireKindOf(aasEv.Type), "")
}

// aasChangeKindOf collapses the AAS event types into the three change kinds
// that order routed events (deleted -> created -> updated). It keeps the
// native granularity of the source: SmRefDeleted still sorts as a delete so a
// reference removal precedes the additions of the same write, even though
// aasChangeSemantic puts it on the wire as Updated.
func aasChangeKindOf(t event.AasEventType) changeKind {
	switch t {
	case event.AasCreated, event.SmRefAdded:
		return kindCreated
	case event.AasDeleted, event.SmRefDeleted:
		return kindDeleted
	default:
		return kindUpdated // AasUpdated, AssetInformationSet
	}
}
