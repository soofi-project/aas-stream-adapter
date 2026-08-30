package route

import (
	"context"
	"log/slog"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// routeAasEvent routes an AAS-level change event to the registrations
// observing that AAS (ObservedKind "AssetAdministrationShell", IDTA
// Discussion Paper Sec. 5.3 — e.g. "notify on new submodel added"). Only the
// change perspective supports AAS-level events: the observable perspective
// has no translation for AAS lifecycle yet, so they are dropped there.
func (r *BasicEventElementRouter) routeAasEvent(ctx context.Context, aasEv *event.AasEvent, log *slog.Logger) []routedEvent {
	if r.Perspective == PerspectiveObservable {
		log.DebugContext(ctx, "route: dropping AAS event under observable perspective (not yet supported)",
			"change_type", aasEv.ChangeType())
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
// emitChange for submodel events: two distinct BEEs observing the same AAS
// towards the same destination emit two events with distinct `source`,
// duplicate registrations of the same BEE collapse.
func (r *BasicEventElementRouter) emitAasChange(ctx context.Context, aasEv *event.AasEvent, aasID string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	sortRegistrations(regs)
	type changeKey struct{ topic, broker, beePath string }
	seen := make(map[changeKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		k := changeKey{topic: reg.MessageTopic, broker: reg.MessageBroker, beePath: reg.EventElementIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		r.warnUnmappedBroker(ctx, k.broker, aasID, log)

		ev := aasEv
		if src := sourceReference(reg); src != nil {
			// Per-registration shallow copy: the shared event must not be
			// mutated across destinations.
			cp := *aasEv
			cp.SourceReference = src
			ev = &cp
		}
		out = append(out, newRoutedEvent(
			mirror.RoutedEvent{Event: ev, Topic: k.topic, BrokerRef: k.broker},
			aasChangeKindOf(aasEv.Type), "", reg.ObservedIDShortPath))
	}
	return out
}

// aasChangeKindOf collapses the AAS event types into the three change kinds,
// mirroring aasChangeSemantic in event/payload.go for create/update/delete
// grouping consistency.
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
