package event

import (
	"fmt"
	"strings"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// ToIDTAPayload maps an internal change Event and its Envelope to the IDTA
// wire-format IDTAEventPayload.
//
// The Event says what changed, the Envelope which registration it is
// delivered for: `source` and `sourceSemanticId` describe the matched
// BasicEventElement and come from env only, so the zero Envelope (the
// passthrough / DB-mirror case) omits them. ChangeType always carries the
// change-type IRI. env.Observable, when set, replaces the observableReference
// derived from the event. The timestamp is normalised to UTC. Topic is the
// publisher's to set, since only it knows where the event goes.
//
// sem supplies the change-type IRIs (see LoadChangeTypeSemantics).
func ToIDTAPayload(ev Event, env Envelope, sem ChangeTypeSemantics) (IDTAEventPayload, error) {
	var (
		p   IDTAEventPayload
		err error
	)
	switch e := ev.(type) {
	case *AasEvent:
		p, err = aasPayload(e, sem)
	case *SubmodelEvent:
		p, err = submodelPayload(e, sem)
	case *ConceptDescriptionEvent:
		p, err = conceptDescriptionPayload(e, sem)
	default:
		return IDTAEventPayload{}, fmt.Errorf("event: cannot map %T to IDTAEventPayload", ev)
	}
	if err != nil {
		return IDTAEventPayload{}, err
	}
	if err := applyEnvelope(&p, env); err != nil {
		return IDTAEventPayload{}, err
	}
	p.Timestamp = p.Timestamp.UTC()
	return p, nil
}

// applyEnvelope writes the envelope's fields onto the payload. A reference
// that is set but cannot be serialised is an error rather than an omission:
// `source` is mandatory in Part 1 whenever a BasicEventElement exists.
func applyEnvelope(p *IDTAEventPayload, env Envelope) error {
	p.CommitID = env.CommitID
	var err error
	if p.Source, err = aasref.ReferenceJSONStrict(env.Source); err != nil {
		return fmt.Errorf("event: source: %w", err)
	}
	if p.SourceSemanticID, err = aasref.ReferenceJSONStrict(env.SourceSemanticID); err != nil {
		return fmt.Errorf("event: sourceSemanticId: %w", err)
	}
	if env.Observable == nil {
		return nil
	}
	// The override wins for both observable fields, including a nil
	// semanticId, which omits the field: the translation decided which
	// element observableSemanticId belongs to.
	if p.ObservableReference, err = aasref.ReferenceJSONStrict(env.Observable); err != nil {
		return fmt.Errorf("event: observableReference: %w", err)
	}
	if p.ObservableSemanticID, err = aasref.ReferenceJSONStrict(env.ObservableSemanticID); err != nil {
		return fmt.Errorf("event: observableSemanticId: %w", err)
	}
	return nil
}

func aasPayload(e *AasEvent, sem ChangeTypeSemantics) (IDTAEventPayload, error) {
	semID, err := aasChangeSemantic(e.Type, sem)
	if err != nil {
		return IDTAEventPayload{}, err
	}

	// Everything but a shell delete carries the full current shell: the
	// differential events (submodel reference added or removed, asset
	// information set) are only meaningful to a consumer together with the
	// shell they changed, and a Created/Updated without payload cannot be
	// mapped at all. AasDeleted synthesises an id-only shell (no fullDocument
	// from the source); the changed object is already identified by
	// ObservableReference, so its payload stays empty.
	//
	// payload is declared as `any` (not map[string]interface{}) so the zero
	// value is a true nil interface; a nil map wrapped in `any` is not == nil.
	var payload any
	if e.Type != AasDeleted {
		payload, err = jsonizable(e.AAS)
		if err != nil {
			return IDTAEventPayload{}, err
		}
	}

	return IDTAEventPayload{
		ChangeType:          semID,
		ObservableReference: aasObservableRef(e),
		Timestamp:           e.OccurredAt(),
		Payload:             payload,
	}, nil
}

func aasObservableRef(e *AasEvent) map[string]any {
	return ModelReference("AssetAdministrationShell", e.AAS.ID())
}

// aasChangeSemantic maps an AAS event type to its wire change type. The
// change type describes the entity observableReference names, the shell, so
// only the shell's own lifecycle maps to Created and Deleted. An added or
// removed submodel reference leaves the shell alive and goes out as Updated
// with the shell as it is after the change: sent as Created it would announce
// a shell that already exists, sent as Deleted (payload-less by wire
// convention) it would be indistinguishable from a shell delete. The
// PostgreSQL source reports the same writes as AasUpdated, so both backends
// agree on the wire.
func aasChangeSemantic(t AasEventType, sem ChangeTypeSemantics) (string, error) {
	switch t {
	case AasCreated:
		return sem.Created, nil
	case AasUpdated, AssetInformationSet, SmRefAdded, SmRefDeleted:
		return sem.Updated, nil
	case AasDeleted:
		return sem.Deleted, nil
	default:
		return "", fmt.Errorf("event: unknown AasEventType %d", t)
	}
}

func submodelPayload(e *SubmodelEvent, sem ChangeTypeSemantics) (IDTAEventPayload, error) {
	semID, err := submodelChangeSemantic(e.Type, sem)
	if err != nil {
		return IDTAEventPayload{}, err
	}

	// payload is `any` rather than map[string]interface{}; see the comment in
	// aasPayload on why a nil map wrapped in `any` would break nil-checks.
	//
	// Synthesized events (observable-perspective translation) may carry
	// an SmCreated/SmUpdated type with a nil Submodel — the observable's state
	// then lives in Element (extracted from the post-image), or the payload
	// stays empty.
	var payload any
	switch e.Type {
	case SmCreated, SmUpdated:
		switch {
		case e.Submodel != nil:
			if payload, err = jsonizable(e.Submodel); err != nil {
				return IDTAEventPayload{}, err
			}
		case e.Element != nil:
			if payload, err = jsonizable(e.Element); err != nil {
				return IDTAEventPayload{}, err
			}
		}
	case SmeCreated, SmeUpdated:
		if e.Element != nil {
			if payload, err = jsonizable(e.Element); err != nil {
				return IDTAEventPayload{}, err
			}
		}
	}

	return IDTAEventPayload{
		ChangeType:           semID,
		ObservableReference:  submodelObservableRef(e),
		ObservableSemanticID: submodelObservableSemanticID(e),
		Timestamp:            e.OccurredAt(),
		Payload:              payload,
	}, nil
}

func submodelObservableRef(e *SubmodelEvent) map[string]any {
	// The observable-perspective translation pins the reference to the
	// registered observable through Envelope.Observable (applyEnvelope),
	// which replaces what is derived here.
	switch e.Type {
	case SmeCreated, SmeUpdated, SmeDeleted:
		// Prefer the full idShort path: for a deep element the leaf idShort
		// alone would collapse "SMC_1.P" to "P" and misaddress the reference.
		path := e.ElementIDShortPath
		if path == "" && e.Type != SmeDeleted && e.Element != nil {
			// This fallback addresses the reference correctly, but it does NOT
			// make an empty ElementIDShortPath harmless: it only hides one. The
			// bridge's router reads SubmodelEvent.ElementIDShortPath directly
			// as the event's change path, with no fallback, and an empty one
			// degrades an element change into a submodel-level event that fans
			// out to every BasicEventElement registration. A source that leaves
			// the field unset therefore looks perfectly healthy on the wire
			// while breaking routing -- exactly how an earlier PostgreSQL bug
			// that left the path empty survived undetected. Sources must set
			// the path; this stays because the observable-perspective
			// translation stage (internal/route/perspective.go) synthesizes
			// events that legitimately rely on it.
			if idShort := e.Element.IDShort(); idShort != nil {
				path = *idShort
			}
		}
		if path == "" {
			return ModelReference("Submodel", e.SubmodelID)
		}
		elemKeys := ElementPathKeys(path, elementKeyType(e))
		typeAncestorKeys(elemKeys, e.AncestorKeyTypes)
		keys := append([]aasref.Key{{Type: "Submodel", Value: e.SubmodelID}}, elemKeys...)
		return aasref.ModelReference(keys)
	default:
		// SmCreated, SmUpdated, SmDeleted. Synthesized events may carry
		// only the submodel ID, not the full submodel.
		if e.Submodel != nil {
			return ModelReference("Submodel", e.Submodel.ID())
		}
		return ModelReference("Submodel", e.SubmodelID)
	}
}

// elementKeyType resolves the concrete key type of an element event's
// element: from the element itself, else from its pre-image, else from the
// type the source recorded, else the abstract "SubmodelElement".
func elementKeyType(e *SubmodelEvent) string {
	switch {
	case e.Element != nil:
		return aasref.ElementKeyType(e.Element)
	case e.PriorElement != nil:
		return aasref.ElementKeyType(e.PriorElement)
	case e.ElementKeyType != "":
		return e.ElementKeyType
	default:
		return aasref.GenericSubmodelElementKeyType
	}
}

// ElementPathKeys turns an idShort path within a submodel ("SMC_1.P",
// "SML_1[0].P") into reference keys, one per level (AAS Part 1): each idShort
// is a key, and each list position is a key of its own whose value is the
// integer index (AASd-128). leafType types the last key. The path alone only
// reveals the leaf's class, so an ancestor directly followed by a position is
// typed SubmodelElementList and any other ancestor gets the abstract
// "SubmodelElement". A change event's reference replaces those with the
// concrete types the source recorded (SubmodelEvent.AncestorKeyTypes).
func ElementPathKeys(path, leafType string) []aasref.Key {
	var keys []aasref.Key
	for _, seg := range strings.Split(path, ".") {
		name := seg
		var idx []string
		if i := strings.IndexByte(seg, '['); i >= 0 {
			name = seg[:i]
			for _, part := range strings.Split(seg[i+1:], "[") {
				idx = append(idx, strings.TrimSuffix(part, "]"))
			}
		}
		if name != "" {
			keys = append(keys, aasref.Key{Type: aasref.GenericSubmodelElementKeyType, Value: name})
		}
		for _, n := range idx {
			if len(keys) > 0 {
				keys[len(keys)-1].Type = "SubmodelElementList"
			}
			keys = append(keys, aasref.Key{Type: aasref.GenericSubmodelElementKeyType, Value: n})
		}
	}
	if len(keys) > 0 {
		keys[len(keys)-1].Type = leafType
	}
	return keys
}

// typeAncestorKeys sets the types of the ancestor keys of an element path
// (all keys but the last) from ancestorTypes, outermost first. It leaves the
// keys as they are unless there is exactly one type per ancestor key, so a
// path with list positions, whose keys do not map one to one onto idShort
// segments, keeps the types ElementPathKeys derived.
func typeAncestorKeys(keys []aasref.Key, ancestorTypes []string) {
	if len(ancestorTypes) == 0 || len(ancestorTypes) != len(keys)-1 {
		return
	}
	for i, t := range ancestorTypes {
		if t != "" {
			keys[i].Type = t
		}
	}
}

// submodelObservableSemanticID resolves observableSemanticId as the
// semanticId of the element the derived observableReference names -- the
// changed element (its pre-image for a delete) or the submodel. An
// Envelope.Observable override replaces it (applyEnvelope).
func submodelObservableSemanticID(e *SubmodelEvent) map[string]any {
	switch e.Type {
	case SmeCreated, SmeUpdated:
		if e.Element != nil {
			return aasref.ReferenceJSON(e.Element.SemanticID())
		}
	case SmeDeleted:
		if e.PriorElement != nil {
			return aasref.ReferenceJSON(e.PriorElement.SemanticID())
		}
	default:
		if e.Submodel != nil {
			return aasref.ReferenceJSON(e.Submodel.SemanticID())
		}
	}
	return nil
}

func submodelChangeSemantic(t SubmodelEventType, sem ChangeTypeSemantics) (string, error) {
	switch t {
	case SmCreated, SmeCreated:
		return sem.Created, nil
	case SmUpdated, SmeUpdated:
		return sem.Updated, nil
	case SmDeleted, SmeDeleted:
		return sem.Deleted, nil
	default:
		return "", fmt.Errorf("event: unknown SubmodelEventType %d", t)
	}
}

// ModelReference builds a typed AAS Reference map with type "ModelReference"
// and a keys array. keyTypesAndValues alternates between key type and key value
// (e.g. "Submodel", "urn:sm:1", "Property", "temperature").
func ModelReference(keyTypesAndValues ...string) map[string]any {
	keys := make([]aasref.Key, len(keyTypesAndValues)/2)
	for i := 0; i+1 < len(keyTypesAndValues); i += 2 {
		keys[i/2] = aasref.Key{Type: keyTypesAndValues[i], Value: keyTypesAndValues[i+1]}
	}
	return aasref.ModelReference(keys)
}

// ObservableReferenceID extracts a string identifier from an observable
// Reference map for use as a Kafka message key or logging. It joins all key
// values with "/" (matching the earlier plain-string format so Kafka partition
// assignment and downstream consumers stay compatible).
func ObservableReferenceID(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok || len(rawKeys) == 0 {
		return ""
	}
	var vals []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		if v, ok := key["value"].(string); ok {
			vals = append(vals, v)
		}
	}
	if len(vals) == 0 {
		return ""
	}
	return strings.Join(vals, "/")
}

func conceptDescriptionPayload(e *ConceptDescriptionEvent, sem ChangeTypeSemantics) (IDTAEventPayload, error) {
	semID, err := conceptDescriptionChangeSemantic(e.Type, sem)
	if err != nil {
		return IDTAEventPayload{}, err
	}

	// payload is `any` rather than map[string]interface{}; see the comment in
	// aasPayload on why a nil map wrapped in `any` would break nil-checks.
	var payload any
	if e.Type == CdCreated || e.Type == CdUpdated {
		if payload, err = jsonizable(e.ConceptDescription); err != nil {
			return IDTAEventPayload{}, err
		}
	}

	return IDTAEventPayload{
		ChangeType:          semID,
		ObservableReference: conceptDescriptionObservableRef(e),
		Timestamp:           e.OccurredAt(),
		Payload:             payload,
	}, nil
}

func conceptDescriptionObservableRef(e *ConceptDescriptionEvent) map[string]any {
	return ModelReference("ConceptDescription", e.ConceptDescription.ID())
}

func conceptDescriptionChangeSemantic(t ConceptDescriptionEventType, sem ChangeTypeSemantics) (string, error) {
	switch t {
	case CdCreated:
		return sem.Created, nil
	case CdUpdated:
		return sem.Updated, nil
	case CdDeleted:
		return sem.Deleted, nil
	default:
		return "", fmt.Errorf("event: unknown ConceptDescriptionEventType %d", t)
	}
}

// jsonizable converts an AAS SDK object to its JSON-able map representation
// via the SDK jsonization helper (the inverse of the *FromJsonable helpers
// the source adapters use). The wire encoder marshals this map directly.
func jsonizable(obj aastypes.IClass) (map[string]interface{}, error) {
	m, err := jsonization.ToJsonable(obj)
	if err != nil {
		return nil, fmt.Errorf("event: jsonize %T: %w", obj, err)
	}
	return m, nil
}
