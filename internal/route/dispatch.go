package route

import (
	"context"
	"log/slog"
	"sort"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// dispatcher turns the registrations that matched one change into outgoing
// events. It is shared by the submodel, AAS and ConceptDescription routing:
//
//   - only registrations whose BasicEventElement admits the change's kind
//     take part (changeTypeVocabulary);
//   - registrations that would deliver the same event to the same
//     destination collapse into one;
//   - each outgoing event carries its registration's Envelope (source,
//     sourceSemanticId, and for the observable perspective the observable);
//   - invalid registrations and unmapped broker references are reported once,
//     not on every change.
//
// What differs per entity — how a change is looked up, which change kind it
// carries, and which perspective applies — stays with the caller.
type dispatcher struct {
	vocab changeTypeVocabulary
	// knownBroker reports whether a configured sink is mapped to a
	// messageBroker reference key; nil maps none (single-sink mode).
	knownBroker func(brokerKey string) bool

	// warnedBrokers gates the unmapped-messageBroker warning to once per
	// distinct reference, so a hot submodel does not flood the log.
	warnedBrokers sync.Map
	// checkedRegistrations gates warnInvalidRegistration to once per
	// registration, for the same reason.
	checkedRegistrations sync.Map
}

// change delivers ev at its native granularity once per (BasicEventElement
// identity, destination), where a BEE's identity is (containing SubmodelID,
// idShort path) — the path alone is not unique across submodels sharing a
// template — and duplicate registrations of the same BEE collapse.
// Registrations whose BEE path is unknown share the empty identity and
// collapse per destination. Only registrations that admit wire take part. kind
// orders the event among the fan-out (ordering.go), wire is the change kind it
// carries on the wire; they differ for an AAS submodel-reference removal.
// Every outgoing event shares ev unmodified; what differs per registration
// travels in its Envelope.
func (d *dispatcher) change(
	ctx context.Context,
	ev event.Event,
	containingID string,
	regs []scanner.DiscoveredEventElement,
	log *slog.Logger,
	kind changeKind,
	wire changeKind,
	elementIDShortPath string,
) []routedEvent {
	sortRegistrations(regs)
	type changeKey struct{ topic, broker, beeSubmodelID, beePath string }
	seen := make(map[changeKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		// Filter before dedup, so a BEE restricted to another kind can never
		// claim the identity a matching duplicate would have used.
		if !d.vocab.admits(reg, wire) {
			continue
		}
		k := changeKey{topic: reg.MessageTopic, broker: reg.MessageBroker, beeSubmodelID: reg.SubmodelID, beePath: reg.EventElementIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		d.warnUnmappedBroker(ctx, k.broker, containingID, log)

		env := d.envelope(ctx, reg, log)
		out = append(out, newRoutedEvent(
			mirror.RoutedEvent{Event: ev, Envelope: env, Topic: k.topic, BrokerRef: k.broker},
			kind, elementIDShortPath, reg.ObservedIDShortPath))
	}
	return out
}

// observable translates the submodel change into the registered observable's
// lifecycle (perspective.go), once per (observable, destination). When
// several BEEs observe the same observable towards the same destination, the
// first in sort order wins for `source`. Translations yielding no event
// (matrix cases 8 and 12) are skipped, as is any registration whose
// ObservedKind is "", "AssetAdministrationShell", or "ConceptDescription"
// (unroutableObservedKind, perspective.go): the observable perspective has
// no lifecycle translation for those kinds, and they must not be allowed to
// occupy the whole-submodel dedup key and shadow a genuine ObservedKind ==
// "Submodel" registration on the same (topic, broker).
func (d *dispatcher) observable(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	sortRegistrations(regs)
	// Every registration matched the same submodel, so (observed path,
	// destination) identifies the observable; no submodel ID needed in the key.
	type observableKey struct{ topic, broker, observedPath string }
	seen := make(map[observableKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		if unroutableObservedKind(reg.ObservedKind) {
			continue
		}
		k := observableKey{topic: reg.MessageTopic, broker: reg.MessageBroker, observedPath: reg.ObservedIDShortPath}
		if _, dup := seen[k]; dup {
			continue
		}

		translated, observable, err := translateObservable(sme, submodelID, changePath, reg)
		if err != nil {
			// Unreachable in practice: the path-derived fallback is always a
			// valid Reference. Kept so a future builder error cannot pass a
			// malformed observable on.
			log.WarnContext(ctx, "route: skipping registration whose observable has no valid Reference",
				"submodel_id", submodelID, "bee_path", reg.EventElementIDShortPath, "error", err)
			continue
		}
		if translated == nil {
			continue
		}
		// Filter on the observable's translated lifecycle, not the raw change
		// (a child's delete is an update of the observed container), and
		// before claiming the dedup key: BEEs modelled per change type
		// (create/update/delete) on one observable and destination share that
		// key, and the one that matches must not lose it to one that does not.
		if !d.vocab.admits(reg, changeKindOf(translated.Type)) {
			continue
		}
		seen[k] = struct{}{}
		env := d.envelope(ctx, reg, log)
		env.Observable, env.ObservableSemanticID = observable.ref, observable.semanticID
		d.warnUnmappedBroker(ctx, k.broker, submodelID, log)
		out = append(out, newRoutedEvent(
			mirror.RoutedEvent{Event: translated, Envelope: env, Topic: k.topic, BrokerRef: k.broker},
			changeKindOf(translated.Type), reg.ObservedIDShortPath, reg.ObservedIDShortPath))
	}
	return out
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

// warnUnmappedBroker surfaces a non-empty messageBroker reference that no
// configured sink is mapped to, once per distinct reference: the event goes
// to the default sink rather than being dropped. broker is the canonical
// reference key (aasref.ReferenceKey). Without knownBroker no reference is
// mapped, so every non-empty one is reported.
func (d *dispatcher) warnUnmappedBroker(ctx context.Context, broker, containingID string, log *slog.Logger) {
	if broker == "" {
		return
	}
	if d.knownBroker != nil && d.knownBroker(broker) {
		return
	}
	if _, warned := d.warnedBrokers.LoadOrStore(broker, struct{}{}); !warned {
		log.WarnContext(ctx, "route: messageBroker reference not mapped to a sink, publishing to default sink",
			"message_broker", aasref.DescribeReferenceKey(broker), "submodel_id", containingID)
	}
}

// envelope returns the Envelope one registration contributes: `source` (the
// BEE) and `sourceSemanticId` (the BEE's own semanticId). sourceSemanticId
// describes the element `source` names, so it only travels with a known
// `source`. A part that is not a valid Reference is replaced by its
// path-derived form (`source`) or omitted (`sourceSemanticId`), and
// warnInvalidRegistration reports it once per registration.
func (d *dispatcher) envelope(ctx context.Context, reg scanner.DiscoveredEventElement, log *slog.Logger) event.Envelope {
	d.warnInvalidRegistration(ctx, reg, log)
	src, err := sourceReference(reg)
	if err != nil || src == nil {
		return event.Envelope{}
	}
	sem, err := aasref.TypedReference(reg.SemanticID)
	if err != nil {
		sem = nil
	}
	return event.Envelope{Source: src, SourceSemanticID: sem}
}

// warnInvalidRegistration reports, once per registration rather than on
// every matching event, which of its references are not valid Part 1
// References and what the router does instead. A registration is identified
// by its BasicEventElement (containing submodel and idShort path).
func (d *dispatcher) warnInvalidRegistration(ctx context.Context, reg scanner.DiscoveredEventElement, log *slog.Logger) {
	key := reg.SubmodelID + "\x00" + reg.EventElementIDShortPath + "\x00" + reg.ObservedTargetID + "\x00" + reg.ObservedIDShortPath
	if _, done := d.checkedRegistrations.LoadOrStore(key, struct{}{}); done {
		return
	}
	attrs := []any{"submodel_id", reg.SubmodelID, "bee_path", reg.EventElementIDShortPath}
	if len(reg.EventElementKeys) > 0 {
		if _, err := aasref.TypedModelReference(reg.EventElementKeys); err != nil {
			log.WarnContext(ctx, "route: the BasicEventElement key chain is not a valid Reference, deriving source from its idShort path (or omitting it)",
				append(attrs, "error", err)...)
		}
	}
	if _, err := aasref.TypedReference(reg.SemanticID); err != nil {
		log.WarnContext(ctx, "route: the BasicEventElement semanticId is not a valid Reference, omitting sourceSemanticId",
			append(attrs, "error", err)...)
	}
	if len(reg.ObservedKeys) > 0 {
		if _, err := aasref.TypedModelReference(reg.ObservedKeys); err != nil {
			log.WarnContext(ctx, "route: the observed reference is not a valid Reference, deriving the observable from the observed path",
				append(attrs, "error", err)...)
		}
	}
	if _, err := aasref.TypedReference(reg.ObservedSemanticID); err != nil {
		log.WarnContext(ctx, "route: the observed referredSemanticId is not a valid Reference, omitting it as observableSemanticId",
			append(attrs, "error", err)...)
	}
}
