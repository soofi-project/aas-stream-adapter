package route

import (
	"context"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// routeConceptDescriptionEvent routes a ConceptDescription-level change event
// to the registrations observing that ConceptDescription (ObservedKind
// "ConceptDescription"). Only the change perspective supports
// ConceptDescription-level events: the observable perspective has no
// translation for ConceptDescription lifecycle yet, so they are dropped
// there.
func (r *BasicEventElementRouter) routeConceptDescriptionEvent(ctx context.Context, cdEv *event.ConceptDescriptionEvent, log *slog.Logger) []routedEvent {
	if r.Perspective == PerspectiveObservable {
		log.DebugContext(ctx, "route: dropping ConceptDescription event under observable perspective (not yet supported)",
			"change_type", cdEv.ChangeType())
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
// same dedup semantics as emitChange/emitAasChange: two distinct BEEs
// observing the same ConceptDescription towards the same destination emit
// two events with distinct `source`, duplicate registrations of the same BEE
// collapse.
func (r *BasicEventElementRouter) emitConceptDescriptionChange(ctx context.Context, cdEv *event.ConceptDescriptionEvent, cdID string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	sortRegistrations(regs)
	return r.emitToDestinations(ctx, cdID, regs, log, cdChangeKindOf(cdEv.Type), cdChangeKindOf(cdEv.Type), "",
		func(src, srcSem map[string]any) event.Event {
			if src == nil {
				return cdEv
			}
			// Per-registration shallow copy: the shared event must not be
			// mutated across destinations.
			cp := *cdEv
			cp.SourceReference = src
			cp.SourceSemanticID = srcSem
			return &cp
		})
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
