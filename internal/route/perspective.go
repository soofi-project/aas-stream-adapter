package route

import (
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// Perspective selects what the bridge delivers per matched registration
// (docs/bridge.md, "Event perspectives").
type Perspective string

const (
	// PerspectiveChange (default, Discussion-Paper-conform): the event is
	// delivered at its native granularity; observableReference points at the
	// actually changed element, source at the registered BasicEventElement.
	PerspectiveChange Perspective = "change"
	// PerspectiveObservable (opt-in): a translation stage derives the
	// registered observable's lifecycle from the case matrix on
	// translateObservable;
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

// unroutableObservedKind reports whether a registration's resolved
// ObservedKind is one the submodel-target routing path cannot route: ""
// (malformed or unsupported observed reference, e.g. a leading GlobalReference
// key), "AssetAdministrationShell" (AAS-level observation), or
// "ConceptDescription" (ConceptDescription-level observation). All three
// resolve to an empty ObservedIDShortPath (aasref.ExtractObservedTarget/observedTarget)
// and would therefore land under the same index key as a genuine
// whole-submodel observation (ObservedKind == "Submodel", also empty path) —
// they must never occupy entries/byTargetID. The observable perspective must
// not hide that gap: a registration this reports true for does not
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
// a change event (observable perspective). changePath is the event's path
// within the submodel ("" for submodel-level events). It returns nil when the
// observable emits no event (cases 8 and 12).
//
// Case matrix, with p_C the changed path and p_O the observed path:
//
//	#   p_C relative to p_O        change   check (post-image)  lifecycle of O
//	1   equal                      created  -                   created
//	2   equal                      updated  -                   updated
//	3   equal                      deleted  -                   deleted
//	4   below (O is a container)   created  -                   updated
//	5   below                      updated  -                   updated
//	6   below                      deleted  -                   updated
//	7   above (parent/ancestor)    created  O present           created
//	8   above                      created  O absent            no event
//	9   above                      updated  O present           updated
//	10  above                      updated  O absent            deleted
//	11  above                      deleted  -                   deleted
//	12  foreign branch             any      -                   no event
//
// Submodel-level events have p_C = "", above every observable: SmDeleted is
// case 11, SmCreated case 7/8, SmUpdated case 9/10. A BasicEventElement with
// an empty observed path (the whole submodel) falls into cases 4-6 for element
// events and 1-3 for submodel events.
//
// Cases 9 and 10 are reached only where the change covers what is inside the
// ancestor: an updated atomic element (a list or annotated relationship,
// smdiff.Descends), whose items the sources do not report on their own, and
// a submodel-level update that could not be broken down into its element
// changes. The sources report a changed child of a collection or entity at
// the child itself, so an update of such a container changed only its own
// attributes, and the router's lookup does not match observers below it
// (Index.LookupChange); a submodel update that only changed the submodel's
// own attributes reaches only the whole-submodel observers. Case 10 is the
// spurious delete: within an atomic element, "just deleted" and "never
// existed" look the same in the post-image.
//
// Payload of the synthesized event (design point): the observable's state as
// the event's own commit left it, never a state read elsewhere.
//   - Exact match: the event's own post-image (its element or submodel).
//   - Change below the observed path: the observable extracted from the
//     submodel post-image the source attaches to element events in this
//     perspective (config.SourceConfig.AttachSubmodelPostImage) -- the whole
//     submodel for a submodel-level observable, else the element at the
//     observed path, such as the collection around a changed property.
//     Without a post-image,
//     or when the observed path does not resolve in it (a dangling
//     registration), the payload falls back to the changed child rather
//     than staying empty.
//   - Parent change with the observable present: the observable extracted
//     from the post-image.
//   - Deleted lifecycles carry no payload.
func translateObservable(sme *event.SubmodelEvent, submodelID, changePath string, reg scanner.DiscoveredEventElement) (*event.SubmodelEvent, observableOverride, error) {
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
			// Case 10: atomic parent (or unbroken submodel update) updated,
			// observable absent. Inside it "just deleted" and "never existed"
			// are indistinguishable in the post-image; the matrix emits
			// deleted so a real deletion is never lost. A BEE observing a
			// not-(yet-)existing item of a list therefore sees a spurious
			// delete on every update of the list — documented contract;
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
		switch {
		case sme.Submodel != nil && smLevel:
			out.Submodel = sme.Submodel
			setObservableSemanticID(&obs, out.Submodel, nil)
		case sme.Submodel != nil:
			out.Element = findElementAtPath(sme.Submodel.SubmodelElements(), reg.ObservedIDShortPath)
			setObservableSemanticID(&obs, nil, out.Element)
		}
		if out.Submodel == nil && out.Element == nil {
			// No post-image (a source or mode that does not attach one), or
			// an observed path that does not resolve in it: keep the changed
			// child rather than emit an empty payload. The payload is then
			// not the observable, so observableSemanticId keeps the
			// registration's default.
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
