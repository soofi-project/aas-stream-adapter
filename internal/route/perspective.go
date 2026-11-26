package route

import (
	"context"
	"log/slog"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// Perspective selects what the bridge delivers per matched registration
// (SPEC-observable-perspective-eventing.md).
type Perspective string

const (
	// PerspectiveChange (default, Discussion-Paper-conform): the event is
	// delivered at its native granularity; observableReference points at the
	// actually changed element, source at the registered BasicEventElement.
	PerspectiveChange Perspective = "change"
	// PerspectiveObservable (opt-in): a translation stage derives the
	// registered observable's lifecycle from the SPEC's case matrix;
	// observableReference points at the registered observable. Documented
	// deviation from the Discussion Paper.
	PerspectiveObservable Perspective = "observable"
)

// sourceReference builds the `source` Reference to the registration's
// BasicEventElement: the Submodel key, then one key per level down to the BEE
// (scanner.DiscoveredEventElement.EventElementKeys). When a backend could not
// reconstruct the typed chain, or the chain holds a key type Part 1 does not
// define, the keys are derived from the BEE's idShort path instead, which is
// always valid. Nil when the path is unknown too — `source` is then omitted
// on the wire.
func sourceReference(reg scanner.DiscoveredEventElement) (aastypes.IReference, error) {
	if len(reg.EventElementKeys) > 0 {
		chain := append([]aasref.Key{{Type: "Submodel", Value: reg.SubmodelID}}, reg.EventElementKeys...)
		ref, err := aasref.TypedModelReference(chain)
		if err == nil || reg.EventElementIDShortPath == "" {
			return ref, err
		}
	}
	if reg.EventElementIDShortPath == "" {
		return nil, nil
	}
	return aasref.TypedModelReference(append([]aasref.Key{{Type: "Submodel", Value: reg.SubmodelID}},
		event.ElementPathKeys(reg.EventElementIDShortPath, "BasicEventElement")...))
}

// registrationEnvelope returns the Envelope one registration contributes:
// `source` (the BEE) and `sourceSemanticId` (the BEE's own semanticId).
// sourceSemanticId describes the element `source` names, so it only travels
// with a known `source`. A part that is not a valid Reference is replaced by
// its path-derived form (`source`) or omitted (`sourceSemanticId`), and
// warnInvalidRegistration reports it once per registration.
func (r *BasicEventElementRouter) registrationEnvelope(ctx context.Context, reg scanner.DiscoveredEventElement, log *slog.Logger) event.Envelope {
	r.warnInvalidRegistration(ctx, reg, log)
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
func (r *BasicEventElementRouter) warnInvalidRegistration(ctx context.Context, reg scanner.DiscoveredEventElement, log *slog.Logger) {
	key := reg.SubmodelID + "\x00" + reg.EventElementIDShortPath + "\x00" + reg.ObservedTargetID + "\x00" + reg.ObservedIDShortPath
	if _, done := r.checkedRegistrations.LoadOrStore(key, struct{}{}); done {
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

// unroutableObservedKind reports whether a registration's resolved
// ObservedKind is one the submodel-target routing path cannot route: ""
// (malformed or unsupported observed reference, e.g. a leading GlobalReference
// key), "AssetAdministrationShell" (AAS-level observation), or
// "ConceptDescription" (ConceptDescription-level observation). All three
// resolve to an empty ObservedIDShortPath (aasref.ExtractObservedTarget/observedTarget)
// and would therefore land under the same index key as a genuine
// whole-submodel observation (ObservedKind == "Submodel", also empty path) —
// they must never occupy entries/byTargetID. The observable perspective must
// not paper over that gap: a registration this reports true for does not
// observe reg.SubmodelID at all, so it must be skipped like matrix cases 8/12,
// not translated into a well-formed but false SmCreated/SmUpdated/SmDeleted
// for that submodel.
//
// AAS-kind and ConceptDescription-kind registrations each have their own
// lookup path for change-mode routing (Index.LookupAAS / cdEntries and
// LookupConceptDescription, keyed in separate maps so neither keyspace can
// collide with submodel ids); the observable perspective has no translation
// for AAS-level or ConceptDescription-level lifecycle events yet, so they
// keep dropping under PerspectiveObservable until that is designed.
func unroutableObservedKind(kind string) bool {
	return kind == "" || kind == "AssetAdministrationShell" || kind == "ConceptDescription"
}

// observableReference builds the typed Reference to the REGISTERED observable:
// the BEE's `observed` keys exactly as the model author wrote them (one key per
// level, concrete types). Without usable keys -- none, or one with a key type
// Part 1 does not define -- it falls back to the submodel ID plus keys derived
// from the observed path; an empty observed path observes the whole submodel.
func observableReference(reg scanner.DiscoveredEventElement) (aastypes.IReference, error) {
	if len(reg.ObservedKeys) > 0 {
		if ref, err := aasref.TypedModelReference(reg.ObservedKeys); err == nil {
			return ref, nil
		}
	}
	keys := []aasref.Key{{Type: "Submodel", Value: reg.SubmodelID}}
	if reg.ObservedIDShortPath != "" {
		keys = append(keys, event.ElementPathKeys(reg.ObservedIDShortPath, aasref.GenericSubmodelElementKeyType)...)
	}
	return aasref.TypedModelReference(keys)
}

// observableOverride is what the translation pins observableReference and
// observableSemanticId to: the registered observable, carried in the
// Envelope (event.Envelope.Observable / ObservableSemanticID).
type observableOverride struct {
	ref        aastypes.IReference
	semanticID aastypes.IReference
}

// changeKind collapses the six SubmodelEventTypes into the matrix's three
// change types.
type changeKind int

const (
	kindCreated changeKind = iota
	kindUpdated
	kindDeleted
)

func changeKindOf(t event.SubmodelEventType) changeKind {
	switch t {
	case event.SmCreated, event.SmeCreated:
		return kindCreated
	case event.SmDeleted, event.SmeDeleted:
		return kindDeleted
	default:
		return kindUpdated
	}
}

// translateObservable derives the registered observable's lifecycle event from
// a change event, per the SPEC's 12-case matrix (observable
// perspective). changePath is the event's path within the submodel ("" for
// submodel-level events). It returns nil when the observable emits no event
// (cases 8 and 12).
//
// Payload of the synthesized event (design point): on an exact match the
// event's own post-image; for a change below the observed path, the
// observable's current state as materialized in cache (fed from the
// Maintainer's independent whole-document stream) -- falling back to just the
// changed child when there is no usable cached state: a nil cache, a cold
// start before the cache's first refresh, or a hit whose observed path never
// resolved against the cached document (a dangling registration). None of
// these ever emit an empty payload; for a parent change with the
// observable present, the observable extracted from the post-image; deleted
// lifecycles carry no payload.
func translateObservable(sme *event.SubmodelEvent, submodelID, changePath string, reg scanner.DiscoveredEventElement, cache *ObservedCache) (*event.SubmodelEvent, observableOverride, error) {
	kind := changeKindOf(sme.Type)
	rel := relate(changePath, reg.ObservedIDShortPath)

	var life changeKind
	// extracted is the observable's state pulled out of the post-image
	// (parent-change cases 7 and 9).
	var extracted aastypes.ISubmodelElement

	switch rel {
	case relExact:
		// Cases 1–3: the observed element itself changed.
		life = kind
	case relChangeBelow:
		// Cases 4–6: a child changed — the observed container was updated.
		life = kindUpdated
	case relChangeAbove:
		if kind == kindDeleted {
			// Case 11 (incl. SmDeleted with changePath ""): parent gone,
			// observable gone.
			life = kindDeleted
			break
		}
		// Cases 7–10: existence check against the post-image. A missing
		// post-image counts as absent.
		if changePath == "" {
			if sme.Submodel != nil {
				extracted = findElementAtPath(sme.Submodel.SubmodelElements(), reg.ObservedIDShortPath)
			}
		} else if rp, ok := relativePath(reg.ObservedIDShortPath, changePath); ok {
			extracted = findElementBelow(sme.Element, rp)
		}
		switch {
		case extracted != nil && kind == kindCreated:
			life = kindCreated // case 7
		case extracted != nil:
			life = kindUpdated // case 9
		case kind == kindCreated:
			return nil, observableOverride{}, nil // case 8: parent created without the observable
		default:
			// Case 10: parent updated, observable absent. Without a pre-image
			// "just deleted" and "never existed" are indistinguishable; the
			// SPEC mandates emitting deleted so a real deletion is never lost.
			// A BEE observing a not-(yet-)existing path therefore sees a
			// spurious delete on every parent update — documented contract;
			// consumers must treat deletes idempotently.
			life = kindDeleted
		}
	default:
		return nil, observableOverride{}, nil // case 12: foreign branch (defensive; routing should not match)
	}

	ref, err := observableReference(reg)
	if err != nil {
		return nil, observableOverride{}, err
	}
	// Default for observableSemanticId: the observed reference's
	// referredSemanticId, which survives deletes. Replaced below by the
	// observable's own semanticId wherever its state is at hand. The field is
	// optional, so one that is not a valid Reference is omitted (reported by
	// warnInvalidRegistration), rather than costing the event.
	defaultSem, err := aasref.TypedReference(reg.ObservedSemanticID)
	if err != nil {
		defaultSem = nil
	}
	obs := observableOverride{ref: ref, semanticID: defaultSem}
	out := &event.SubmodelEvent{
		SubmodelID:         submodelID,
		ElementIDShortPath: reg.ObservedIDShortPath,
		Timestamp:          sme.Timestamp,
	}

	smLevel := reg.ObservedIDShortPath == ""
	switch life {
	case kindCreated:
		if smLevel {
			out.Type = event.SmCreated
		} else {
			out.Type = event.SmeCreated
		}
	case kindUpdated:
		if smLevel {
			out.Type = event.SmUpdated
		} else {
			out.Type = event.SmeUpdated
		}
	case kindDeleted:
		if smLevel {
			out.Type = event.SmDeleted
		} else {
			out.Type = event.SmeDeleted
		}
		return out, obs, nil // deleted lifecycles carry no payload
	}

	switch rel {
	case relExact:
		out.Submodel = sme.Submodel
		out.Element = sme.Element
		setObservableSemanticID(&obs, out.Submodel, out.Element)
	case relChangeBelow:
		state, ok := cache.Get(reg.ObservedKind, reg.ObservedTargetID, reg.ObservedIDShortPath)
		if ok && (state.submodel != nil || state.element != nil) {
			out.Submodel = state.submodel
			out.Element = state.element
			setObservableSemanticID(&obs, out.Submodel, out.Element)
		} else {
			// Cold start / disabled cache, or a hit whose observed path never
			// resolved against the cached document (dangling registration):
			// preserve today's fallback rather than emit an empty payload.
			// The payload is then the changed child, not the observable, so
			// observableSemanticId keeps the registration's default.
			out.Element = sme.Element
		}
	case relChangeAbove:
		out.Element = extracted
		setObservableSemanticID(&obs, nil, extracted)
	}
	return out, obs, nil
}

// setObservableSemanticID sets observableSemanticId from the observable's own
// state (Part 1: the semanticId of the referable that defines the event's
// scope). An observable without a semanticId leaves the registration's
// default in place.
func setObservableSemanticID(obs *observableOverride, sm aastypes.ISubmodel, el aastypes.ISubmodelElement) {
	var ref aastypes.IReference
	switch {
	case el != nil:
		ref = el.SemanticID()
	case sm != nil:
		ref = sm.SemanticID()
	}
	if ref != nil {
		obs.semanticID = ref
	}
}
