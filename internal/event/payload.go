package event

import (
	"encoding/json"
	"fmt"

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
// is layered on top later (see #34/#39); this core never drops an event.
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

	// Only create/update carry a full shell to serialize. Deletes synthesise an
	// id-only shell (no fullDocument from the source); the changed object is
	// already identified by ObservableReference, so the payload stays empty.
	var payload []byte
	if e.Type == AasCreated || e.Type == AasUpdated {
		payload, err = marshalJSONable(e.AAS)
		if err != nil {
			return IDTAEventPayload{}, err
		}
	}

	return IDTAEventPayload{
		SourceSemanticID:    semID,
		ObservableReference: e.AAS.ID(),
		Timestamp:           e.OccurredAt(),
		Payload:             payload,
	}, nil
}

func aasChangeSemantic(t AasEventType, sem ChangeTypeSemantics) (string, error) {
	switch t {
	case AasCreated, SmRefAdded:
		return sem.Created, nil
	case AasUpdated, AssetInformationSet:
		return sem.Updated, nil
	case AasDeleted, SmRefDeleted:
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

	var (
		ref     string
		payload []byte
	)
	switch e.Type {
	case SmCreated, SmUpdated:
		ref = e.Submodel.ID()
		if payload, err = marshalJSONable(e.Submodel); err != nil {
			return IDTAEventPayload{}, err
		}
	case SmDeleted:
		// id-only submodel synthesised by the source; no payload.
		ref = e.Submodel.ID()
	case SmeCreated, SmeUpdated:
		ref = submodelElementRef(e)
		if payload, err = marshalJSONable(e.Element); err != nil {
			return IDTAEventPayload{}, err
		}
	case SmeDeleted:
		ref = submodelElementRef(e)
	}

	return IDTAEventPayload{
		SourceSemanticID:    semID,
		ObservableReference: ref,
		Timestamp:           e.OccurredAt(),
		Payload:             payload,
	}, nil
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

// submodelElementRef references a changed SubmodelElement by its parent
// submodel id and its idShort path. When the element or its idShort is absent
// the reference falls back to the submodel id alone.
func submodelElementRef(e *SubmodelEvent) string {
	if e.Element != nil {
		if idShort := e.Element.IDShort(); idShort != nil && *idShort != "" {
			return e.SubmodelID + "/" + *idShort
		}
	}
	return e.SubmodelID
}

func conceptDescriptionPayload(e *ConceptDescriptionEvent, sem ChangeTypeSemantics) (IDTAEventPayload, error) {
	semID, err := conceptDescriptionChangeSemantic(e.Type, sem)
	if err != nil {
		return IDTAEventPayload{}, err
	}

	var payload []byte
	if e.Type == CdCreated || e.Type == CdUpdated {
		if payload, err = marshalJSONable(e.ConceptDescription); err != nil {
			return IDTAEventPayload{}, err
		}
	}

	return IDTAEventPayload{
		SourceSemanticID:    semID,
		ObservableReference: e.ConceptDescription.ID(),
		Timestamp:           e.OccurredAt(),
		Payload:             payload,
	}, nil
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

// marshalJSONable serializes an AAS SDK object to JSON via the SDK jsonization
// helper (the inverse of the *FromJsonable helpers the source adapters use).
func marshalJSONable(obj aastypes.IClass) ([]byte, error) {
	m, err := jsonization.ToJsonable(obj)
	if err != nil {
		return nil, fmt.Errorf("event: jsonize %T: %w", obj, err)
	}
	return json.Marshal(m)
}
