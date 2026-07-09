package route

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// BasicEventElementRouter is the routing policy of the bridge (cmd/bridge):
// an observed change is published only if a BasicEventElement in the Index
// subscribes to it, and each match is addressed at the destination the
// subscribing element declares (messageTopic / messageBroker).
//
// Only Submodel events are routable — BasicEventElement subscriptions refer to
// submodels (or elements within them), so AAS and ConceptDescription events
// are always dropped. Matching is at submodel granularity today, the only
// granularity the sources emit (cf. #86); element-granular matching arrives
// with the cascade expansion (#100).
type BasicEventElementRouter struct {
	// Index is the routing table of BasicEventElement registrations. Required.
	Index *Index
	// Log receives drop/diagnostic messages. Defaults to slog.Default().
	Log *slog.Logger

	// warnedBrokers gates the unmapped-messageBroker warning to once per
	// distinct reference, so a hot submodel does not flood the log.
	warnedBrokers sync.Map
}

// Route implements mirror.Router. Registrations with an identical destination
// (messageTopic, messageBroker) are deduplicated into a single outgoing event,
// and destinations are ordered deterministically. A non-empty messageBroker
// reference cannot be mapped to a sink yet (there is exactly one configured
// sink); it is surfaced as a warning and the event is published to the default
// sink rather than dropped.
func (r *BasicEventElementRouter) Route(ctx context.Context, ev event.Event) ([]mirror.RoutedEvent, error) {
	log := r.Log
	if log == nil {
		log = slog.Default()
	}

	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil {
		// The drop path exists for unexpected inputs, so log the dynamic type
		// instead of calling ChangeType() on a possibly nil event/typed-nil
		// pointer (which would panic).
		log.DebugContext(ctx, "route: dropping non-submodel event",
			"event_type", fmt.Sprintf("%T", ev))
		return nil, nil
	}

	// SME-level events carry the parent submodel id in SubmodelID; SM-level
	// events carry it only inside the (possibly id-only synthesised) Submodel.
	submodelID := sme.SubmodelID
	if submodelID == "" && sme.Submodel != nil {
		submodelID = sme.Submodel.ID()
	}
	if submodelID == "" {
		log.WarnContext(ctx, "route: dropping submodel event without submodel id",
			"change_type", sme.ChangeType())
		return nil, nil
	}

	regs := r.Index.LookupSubmodel(submodelID)
	if len(regs) == 0 {
		log.DebugContext(ctx, "route: no subscription, dropping submodel event",
			"submodel_id", submodelID, "change_type", sme.ChangeType())
		return nil, nil
	}
	log.DebugContext(ctx, "route: matched submodel event",
		"submodel_id", submodelID, "registrations", len(regs))

	type destination struct{ topic, broker string }
	seen := make(map[destination]struct{}, len(regs))
	dests := make([]destination, 0, len(regs))
	for _, reg := range regs {
		d := destination{topic: reg.MessageTopic, broker: reg.MessageBroker}
		if _, dup := seen[d]; dup {
			continue
		}
		seen[d] = struct{}{}
		dests = append(dests, d)
	}
	// LookupSubmodel iterates a map; sort so the publish order is stable.
	sort.Slice(dests, func(i, j int) bool {
		if dests[i].topic != dests[j].topic {
			return dests[i].topic < dests[j].topic
		}
		return dests[i].broker < dests[j].broker
	})

	out := make([]mirror.RoutedEvent, 0, len(dests))
	for _, d := range dests {
		if d.broker != "" {
			if _, warned := r.warnedBrokers.LoadOrStore(d.broker, struct{}{}); !warned {
				log.WarnContext(ctx, "route: messageBroker reference not mapped to a sink, publishing to default sink",
					"message_broker", d.broker, "submodel_id", submodelID)
			}
		}
		out = append(out, mirror.RoutedEvent{Event: ev, Topic: d.topic, BrokerRef: d.broker})
	}
	return out, nil
}

// Compile-time assertion that BasicEventElementRouter satisfies mirror.Router.
var _ mirror.Router = (*BasicEventElementRouter)(nil)
