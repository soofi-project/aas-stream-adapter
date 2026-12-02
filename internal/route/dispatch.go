package route

import (
	"context"
	"encoding/json"
	"fmt"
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
//   - every BasicEventElement yields its own event per destination, in both
//     perspectives; only duplicate registrations of the same BEE collapse
//     (BEEs whose path is unknown share one identity, see beeIdentity);
//   - each outgoing event carries its registration's Envelope (source,
//     sourceSemanticId, and for the observable perspective the observable);
//   - invalid registrations and unmapped broker references are reported once
//     (an invalid registration again when its references change), not on
//     every change.
//
// What differs per entity — how a change is looked up, which change kind it
// carries, and which perspective applies — stays with the caller.
type dispatcher struct {
	vocab changeTypeVocabulary
	// knownBroker reports whether a configured sink is mapped to a
	// messageBroker reference key; nil maps none (single-sink mode).
	knownBroker func(brokerKey string) bool
	// validTopic reports why the sink a messageBroker reference key selects
	// cannot publish on a messageTopic, or nil when it can; nil checks
	// nothing. A registration whose non-empty topic fails is skipped, so one
	// BasicEventElement with a topic its transport rejects never stops the
	// pipeline for all others.
	validTopic func(brokerKey, topic string) error

	// warnedTopics holds, per BasicEventElement and broker, the topic last
	// reported as rejected: the warning repeats only when the topic changes,
	// and an accepted topic clears the entry, so the set stays one entry per
	// misconfigured BEE.
	warnedTopics sync.Map

	// warnedBrokers gates the unmapped-messageBroker warning to once per
	// distinct reference, so a hot submodel does not flood the log.
	warnedBrokers sync.Map
	// checkedRegistrations gates warnInvalidRegistration to once per
	// registration and content, for the same reason: it maps a
	// registration's identity (registrationIdentity) to the fingerprint of
	// the references last checked, so it holds one entry per registration
	// however often the BEE is edited.
	checkedRegistrations sync.Map
}

// beeIdentity identifies a BasicEventElement: its containing submodel and its
// idShort path. The path alone is not unique across submodels sharing a
// template. Registrations whose BEE path is unknown share the empty path and
// so one identity per submodel.
type beeIdentity struct{ submodelID, path string }

func beeIdentityOf(reg scanner.DiscoveredEventElement) beeIdentity {
	return beeIdentity{submodelID: reg.SubmodelID, path: reg.EventElementIDShortPath}
}

// destinationKey is the dedup key of both perspectives: one event per
// (BasicEventElement, destination). Each BEE is its own subscription and
// names itself as the event's source, so two BEEs never share an event.
// observedPath is set by the observable perspective only: a BEE has one
// observed path, so it changes nothing for a BEE whose path is known, but it
// keeps BEEs of unknown path that observe different elements apart, since
// each of them translates the change into its own observable's lifecycle.
type destinationKey struct {
	topic, broker string
	bee           beeIdentity
	observedPath  string
}

func destinationKeyOf(reg scanner.DiscoveredEventElement) destinationKey {
	return destinationKey{topic: reg.MessageTopic, broker: reg.MessageBroker, bee: beeIdentityOf(reg)}
}

// change delivers ev at its native granularity once per (BasicEventElement,
// destination) (destinationKey); duplicate registrations of the same BEE
// collapse. Only registrations that admit wire take part. kind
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
	seen := make(map[destinationKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		// Filter before dedup, so a BEE restricted to another kind can never
		// claim the identity a matching duplicate would have used.
		if !d.vocab.admits(reg, wire) {
			continue
		}
		k := destinationKeyOf(reg)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		if !d.topicAccepted(ctx, reg, log) {
			continue
		}
		d.warnUnmappedBroker(ctx, k.broker, containingID, log)

		env := d.envelope(ctx, reg, log)
		out = append(out, newRoutedEvent(
			mirror.RoutedEvent{Event: ev, Envelope: env, Topic: k.topic, BrokerRef: k.broker},
			kind, elementIDShortPath, reg.ObservedIDShortPath))
	}
	return out
}

// observable translates the submodel change into the registered observable's
// lifecycle (perspective.go), once per (BasicEventElement, destination)
// (destinationKey), as change does: several BEEs observing the same
// observable towards the same destination each emit their own event, with
// themselves as `source`. Translations yielding no event (matrix cases 8 and
// 12) are skipped, as is any registration whose ObservedKind is "",
// "AssetAdministrationShell", or "ConceptDescription"
// (unroutableObservedKind, perspective.go): the observable perspective has
// no lifecycle translation for those kinds.
func (d *dispatcher) observable(ctx context.Context, sme *event.SubmodelEvent, submodelID, changePath string, regs []scanner.DiscoveredEventElement, log *slog.Logger) []routedEvent {
	sortRegistrations(regs)
	seen := make(map[destinationKey]struct{}, len(regs))
	out := make([]routedEvent, 0, len(regs))
	for _, reg := range regs {
		if unroutableObservedKind(reg.ObservedKind) {
			continue
		}
		k := destinationKeyOf(reg)
		k.observedPath = reg.ObservedIDShortPath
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
		// before claiming the dedup key, as change does.
		if !d.vocab.admits(reg, changeKindOf(translated.Type)) {
			continue
		}
		seen[k] = struct{}{}
		if !d.topicAccepted(ctx, reg, log) {
			continue
		}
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
// registration identity, including the containing submodel, so that
// registrations of submodels sharing a template keep their order whatever
// order the index returns them in. sortRoutedEvents applies the final
// emission order later and is stable, so this order breaks its ties.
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
		if a.SubmodelID != b.SubmodelID {
			return a.SubmodelID < b.SubmodelID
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

// topicWarnKey identifies one BasicEventElement on one broker for the
// rejected-topic warning.
type topicWarnKey struct {
	bee    beeIdentity
	broker string
}

// topicAccepted reports whether reg's messageTopic can be published on the
// sink its messageBroker selects. An empty topic always can: the sink's
// configured default topic applies. A rejected topic is reported once, and
// again only after the BEE's topic has changed. The registration is skipped
// for this change rather than published elsewhere: payload.topic must equal the
// BEE's messageTopic, so neither the default topic nor a sanitised name may
// stand in for it.
func (d *dispatcher) topicAccepted(ctx context.Context, reg scanner.DiscoveredEventElement, log *slog.Logger) bool {
	if d.validTopic == nil {
		return true
	}
	key := topicWarnKey{bee: beeIdentityOf(reg), broker: reg.MessageBroker}
	var err error
	if reg.MessageTopic != "" {
		err = d.validTopic(reg.MessageBroker, reg.MessageTopic)
	}
	if err == nil {
		d.warnedTopics.Delete(key)
		return true
	}
	if prev, warned := d.warnedTopics.Swap(key, reg.MessageTopic); !warned || prev != reg.MessageTopic {
		log.WarnContext(ctx, "route: skipping BasicEventElement whose messageTopic its sink cannot publish on",
			"submodel_id", reg.SubmodelID, "bee_path", reg.EventElementIDShortPath,
			"message_topic", reg.MessageTopic, "message_broker", aasref.DescribeReferenceKey(reg.MessageBroker),
			"error", err)
	}
	return false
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

// warnInvalidRegistration reports which of a registration's references are
// not valid Part 1 References and what the router does instead: once per
// registration and content rather than on every matching event. A
// registration is identified by its BasicEventElement and its observed
// target (registrationIdentity); when the checked references of that
// identity change, as after an edit of the BEE, it is checked again.
func (d *dispatcher) warnInvalidRegistration(ctx context.Context, reg scanner.DiscoveredEventElement, log *slog.Logger) {
	id, fp := registrationIdentity(reg), referenceFingerprint(reg)
	if prev, ok := d.checkedRegistrations.Swap(id, fp); ok && prev.(string) == fp {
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

// registrationIdentityKey is what warnInvalidRegistration remembers a
// registration by: its BasicEventElement and the target it observes.
type registrationIdentityKey struct {
	bee                            beeIdentity
	observedTargetID, observedPath string
}

func registrationIdentity(reg scanner.DiscoveredEventElement) registrationIdentityKey {
	return registrationIdentityKey{bee: beeIdentityOf(reg), observedTargetID: reg.ObservedTargetID, observedPath: reg.ObservedIDShortPath}
}

// referenceFingerprint is the content of the four references
// warnInvalidRegistration checks. json.Marshal sorts map keys, so equal
// content gives an equal fingerprint. The values come from decoded JSON or
// BSON and always encode; should one not, fmt's rendering (which also sorts
// map keys) stands in, so a later edit is still noticed.
//
// Registrations whose BEE path is unknown share one identity per observed
// target (beeIdentity). If several of them carry different references, each
// event swaps the fingerprint and warns again. Unknown paths occur only for a
// NULL idshort_path, which BaSyx Go's schema does not allow.
func referenceFingerprint(reg scanner.DiscoveredEventElement) string {
	refs := []any{reg.EventElementKeys, reg.SemanticID, reg.ObservedKeys, reg.ObservedSemanticID}
	b, err := json.Marshal(refs)
	if err != nil {
		return fmt.Sprintf("%#v", refs)
	}
	return string(b)
}
