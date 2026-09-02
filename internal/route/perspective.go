package route

import (
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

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

// sourceReference builds the typed `source` Reference to the registration's
// BasicEventElement. Nil when the backend could not reconstruct the BEE's own
// idShort path (see scanner.DiscoveredEventElement.EventElementIDShortPath) —
// `source` is then omitted on the wire.
func sourceReference(reg scanner.DiscoveredEventElement) map[string]any {
	if reg.EventElementIDShortPath == "" {
		return nil
	}
	return event.ModelReference(
		"Submodel", reg.SubmodelID,
		"BasicEventElement", reg.EventElementIDShortPath,
	)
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

// observableReference builds the typed Reference to the REGISTERED observable
// (submodel ID + observed path); an empty observed path observes the whole
// submodel.
func observableReference(reg scanner.DiscoveredEventElement) map[string]any {
	if reg.ObservedIDShortPath == "" {
		return event.ModelReference("Submodel", reg.SubmodelID)
	}
	return event.ModelReference(
		"Submodel", reg.SubmodelID,
		"SubmodelElement", reg.ObservedIDShortPath,
	)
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
func translateObservable(sme *event.SubmodelEvent, submodelID, changePath string, reg scanner.DiscoveredEventElement, cache *ObservedCache) *event.SubmodelEvent {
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
			return nil // case 8: parent created without the observable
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
		return nil // case 12: foreign branch (defensive; routing should not match)
	}

	out := &event.SubmodelEvent{
		SubmodelID:         submodelID,
		ElementIDShortPath: reg.ObservedIDShortPath,
		Timestamp:          sme.Timestamp,
		ObservableOverride: observableReference(reg),
	}
	// The registered observable's semantic ID (observed.referredSemanticId)
	// survives deletes, so even deleted lifecycles carry it.
	if reg.ObservedSemanticID != nil {
		out.ObservableSemanticID = *reg.ObservedSemanticID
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
		return out // deleted lifecycles carry no payload
	}

	switch rel {
	case relExact:
		out.Submodel = sme.Submodel
		out.Element = sme.Element
	case relChangeBelow:
		state, ok := cache.Get(reg.ObservedKind, reg.ObservedTargetID, reg.ObservedIDShortPath)
		if ok && (state.submodel != nil || state.element != nil) {
			out.Submodel = state.submodel
			out.Element = state.element
		} else {
			// Cold start / disabled cache, or a hit whose observed path never
			// resolved against the cached document (dangling registration):
			// preserve today's fallback rather than emit an empty payload.
			out.Element = sme.Element
		}
	case relChangeAbove:
		out.Element = extracted
	}
	return out
}
