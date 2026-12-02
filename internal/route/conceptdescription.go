package route

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// ConceptDescriptionRouter is the routing policy of the bridge's
// ConceptDescription pipeline: a ConceptDescription change is published once
// per BasicEventElement observing it (ObservedKind "ConceptDescription"),
// addressed at the destination the element declares. Deduplication, the
// change-type restriction and the envelope follow the submodel router
// (dispatcher.change).
//
// It implements only mirror.Router, like AasRouter. Each pipeline needs its
// own router instance; they may share the Index.
type ConceptDescriptionRouter struct {
	// Index is the routing table of BasicEventElement registrations. Required.
	Index *Index
	// Log receives drop/diagnostic messages. Defaults to slog.Default().
	Log *slog.Logger
	// Perspective is the bridge's configured perspective. The observable
	// perspective has no ConceptDescription lifecycle translation yet and
	// drops every ConceptDescription event.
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

// Route implements mirror.Router. Events other than ConceptDescription events
// are dropped.
func (r *ConceptDescriptionRouter) Route(ctx context.Context, ev event.Event) ([]mirror.RoutedEvent, error) {
	r.base.setup(r.Log, r.ChangeTypes, r.KnownBroker, r.ValidTopic)
	cdEv, ok := ev.(*event.ConceptDescriptionEvent)
	if !ok {
		r.base.log.DebugContext(ctx, "route: dropping event the ConceptDescription router does not route",
			"event_type", fmt.Sprintf("%T", ev))
		return nil, nil
	}
	if cdEv == nil {
		return nil, nil
	}
	return finishRouted(r.routeConceptDescriptionEvent(ctx, cdEv, r.base.log)), nil
}

var _ mirror.Router = (*ConceptDescriptionRouter)(nil)

// routeConceptDescriptionEvent routes a ConceptDescription-level change event
// to the registrations observing that ConceptDescription (ObservedKind
// "ConceptDescription"). Only the change perspective supports
// ConceptDescription-level events: the observable perspective has no
// translation for ConceptDescription lifecycle yet, so they are dropped
// there.
func (r *ConceptDescriptionRouter) routeConceptDescriptionEvent(ctx context.Context, cdEv *event.ConceptDescriptionEvent, log *slog.Logger) []routedEvent {
	if r.Perspective == PerspectiveObservable {
		// The id makes the drop traceable per ConceptDescription; nil-safe,
		// since the missing-ConceptDescription check comes after.
		var cdID string
		if cdEv.ConceptDescription != nil {
			cdID = cdEv.ConceptDescription.ID()
		}
		log.DebugContext(ctx, "route: dropping ConceptDescription event under observable perspective (not yet supported)",
			"cd_id", cdID, "change_type", cdEv.ChangeType())
		return nil
	}
	if cdEv.ConceptDescription == nil {
		log.WarnContext(ctx, "route: dropping ConceptDescription event without a ConceptDescription id", "change_type", cdEv.ChangeType())
		return nil
	}
	cdID := cdEv.ConceptDescription.ID()
	regs := r.Index.LookupConceptDescription(cdID)
	if len(regs) == 0 {
		log.DebugContext(ctx, "route: no subscription, dropping ConceptDescription event", "cd_id", cdID, "change_type", cdEv.ChangeType())
		return nil
	}
	return r.emitConceptDescriptionChange(ctx, cdEv, cdID, regs, log)
}

// emitConceptDescriptionChange delivers the ConceptDescription event at its
// native granularity, once per (BasicEventElement identity, destination) —
// same dedup semantics as dispatcher.change: two distinct BEEs
// observing the same ConceptDescription towards the same destination emit
// two events with distinct `source`, duplicate registrations of the same BEE
// collapse.
func (r *ConceptDescriptionRouter) emitConceptDescriptionChange(ctx context.Context, cdEv *event.ConceptDescriptionEvent, cdID string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	return r.base.disp.change(ctx, cdEv, cdID, regs, log, cdChangeKindOf(cdEv.Type), cdChangeKindOf(cdEv.Type), "")
}

// cdChangeKindOf collapses the ConceptDescription event types into the three
// change kinds, mirroring conceptDescriptionChangeSemantic in
// event/payload.go for create/update/delete grouping consistency.
func cdChangeKindOf(t event.ConceptDescriptionEventType) changeKind {
	switch t {
	case event.CdCreated:
		return kindCreated
	case event.CdDeleted:
		return kindDeleted
	default:
		return kindUpdated // CdUpdated
	}
}
