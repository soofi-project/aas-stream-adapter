package event

import (
	"fmt"
	"strings"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// ToIDTAPayload maps an internal change Event to the IDTA wire-format
// IDTAEventPayload for the passthrough / DB-mirror case.
//
// In the mirror case there is no BasicEventElement subscription driving the
// change, so Source (the reference to the EventElement) is left empty while
// SourceSemanticID still carries the change-type IRI. The selective,
// BasicEventElement-driven enrichment (Source, ObservableSemanticID, Topic)
// is layered on top later; this core never drops an event.
//
// sem supplies the change-type IRIs (see LoadChangeTypeSemantics).
func ToIDTAPayload(ev Event, sem ChangeTypeSemantics) (IDTAEventPayload, error) {
	switch e := ev.(type) {
	case *AasEvent:
		return aasPayload(e, sem)
	case *SubmodelEvent:
		return submodelPayload(e, sem)
	case *ConceptDescriptionEvent:
		return conceptDescriptionPayload(e, sem)
	default:
		return IDTAEventPayload{}, fmt.Errorf("event: cannot map %T to IDTAEventPayload", ev)
	}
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
		Source:              e.SourceReference,
		SourceSemanticID:    semID,
		ObservableReference: aasObservableRef(e),
		Timestamp:           e.OccurredAt(),
		Payload:             payload,
	}, nil
}

func aasObservableRef(e *AasEvent) map[string]any {
	return ModelReference("AssetAdministrationShell", e.AAS.ID())
}

// aasChangeSemantic maps an AAS event type to its wire change type. Only
// AasDeleted maps to Deleted: a removed submodel reference leaves the shell
// alive, and Deleted events are payload-less by wire convention, so a
// reference removal sent as Deleted would be indistinguishable from a shell
// delete. It goes out as Updated with the shell as it is after the removal.
func aasChangeSemantic(t AasEventType, sem ChangeTypeSemantics) (string, error) {
	switch t {
	case AasCreated, SmRefAdded:
		return sem.Created, nil
	case AasUpdated, AssetInformationSet, SmRefDeleted:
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
		Source:               e.SourceReference,
		SourceSemanticID:     semID,
		ObservableReference:  submodelObservableRef(e),
		ObservableSemanticID: e.ObservableSemanticID,
		Timestamp:            e.OccurredAt(),
		Payload:              payload,
	}, nil
}

func submodelObservableRef(e *SubmodelEvent) map[string]any {
	// The observable-perspective translation stage pins the reference
	// to the registered observable; it always wins over derivation.
	if e.ObservableOverride != nil {
		return e.ObservableOverride
	}
	switch e.Type {
	case SmeCreated, SmeUpdated:
		// Prefer the full idShort path: for a deep element the leaf idShort
		// alone would collapse "SMC_1.P" to "P" and misaddress the reference.
		if e.ElementIDShortPath != "" {
			return ModelReference("Submodel", e.SubmodelID, "SubmodelElement", e.ElementIDShortPath)
		}
		// This fallback addresses the reference correctly, but it does NOT make
		// an empty ElementIDShortPath harmless: it only hides one. The bridge's
		// router reads SubmodelEvent.ElementIDShortPath directly as the event's
		// change path, with no fallback, and an empty one degrades an element
		// change into a submodel-level event that fans out to every
		// BasicEventElement registration. A source that leaves the field unset
		// therefore looks perfectly healthy on the wire while breaking routing
		// — exactly how an earlier PostgreSQL bug that left the path empty
		// survived undetected. Sources must set the path; this stays because the
		// observable-perspective translation stage (internal/route/perspective.go)
		// synthesizes events that legitimately rely on it.
		if e.Element != nil {
			if idShort := e.Element.IDShort(); idShort != nil && *idShort != "" {
				return ModelReference("Submodel", e.SubmodelID, "SubmodelElement", *idShort)
			}
		}
		return ModelReference("Submodel", e.SubmodelID)
	case SmeDeleted:
		if e.ElementIDShortPath != "" {
			return ModelReference("Submodel", e.SubmodelID, "SubmodelElement", e.ElementIDShortPath)
		}
		return ModelReference("Submodel", e.SubmodelID)
	default:
		// SmCreated, SmUpdated, SmDeleted. Synthesized events may carry
		// only the submodel ID, not the full submodel.
		if e.Submodel != nil {
			return ModelReference("Submodel", e.Submodel.ID())
		}
		return ModelReference("Submodel", e.SubmodelID)
	}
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
// (e.g. "Submodel", "urn:sm:1", "SubmodelElement", "temperature").
func ModelReference(keyTypesAndValues ...string) map[string]any {
	keys := make([]any, len(keyTypesAndValues)/2)
	for i := 0; i < len(keyTypesAndValues); i += 2 {
		keys[i/2] = map[string]any{
			"type":  keyTypesAndValues[i],
			"value": keyTypesAndValues[i+1],
		}
	}
	return map[string]any{
		"type": "ModelReference",
		"keys": keys,
	}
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
		Source:              e.SourceReference,
		SourceSemanticID:    semID,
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
