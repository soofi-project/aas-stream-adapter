package conceptdescription

import (
	"fmt"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// mapChangeEvent converts a raw MongoDB change-stream event (the document
// returned by ChangeStream.Decode) into an event.Event, or returns nil for
// operations that do not map to a ConceptDescription lifecycle event (drop,
// invalidate, dropDatabase, rename).
//
// Mapping:
//
//   - insert  → CdCreated
//   - delete  → CdDeleted
//   - update  → CdUpdated
//   - replace → CdUpdated
//   - other   → nil
func mapChangeEvent(raw bson.Raw) (event.Event, error) {
	ce, err := cdc.DecodeChangeEvent(raw)
	if err != nil {
		return nil, err
	}

	ts := ce.Timestamp()

	switch ce.OperationType {
	case "insert":
		cd, err := decodeConceptDescription(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for insert: %w", err)
		}
		return &event.ConceptDescriptionEvent{
			Type:               event.CdCreated,
			ConceptDescription: cd,
			Timestamp:          ts,
		}, nil

	case "delete":
		// Deletes carry no fullDocument, but with pre-images enabled the
		// removed document arrives as fullDocumentBeforeChange — use it so
		// CdDeleted carries the full entity. Without it (or when it does not
		// decode) we synthesise a minimal ConceptDescription carrying only
		// the id so downstream consumers can still identify which one was
		// removed.
		cd := aastypes.IConceptDescription(nil)
		if len(ce.FullDocumentBeforeChange) > 0 {
			if pre, err := decodeConceptDescription(ce.FullDocumentBeforeChange); err == nil {
				cd = pre
			}
		}
		if cd == nil {
			cd = aastypes.NewConceptDescription(ce.DocumentKey.ID)
		}
		return &event.ConceptDescriptionEvent{
			Type:               event.CdDeleted,
			ConceptDescription: cd,
			Timestamp:          ts,
		}, nil

	case "update", "replace":
		cd, err := decodeConceptDescription(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for %s: %w", ce.OperationType, err)
		}
		return &event.ConceptDescriptionEvent{
			Type:               event.CdUpdated,
			ConceptDescription: cd,
			Timestamp:          ts,
		}, nil

	default:
		// drop, dropDatabase, invalidate, rename → not CD lifecycle events.
		return nil, nil
	}
}

// decodeConceptDescription converts the fullDocument of a change event (BSON)
// into an IConceptDescription via the AAS Go SDK jsonization helper.
//
// The BSON-to-JSON-shaped-map decoding is delegated to cdc.DecodeDocument; the
// resulting map is then handed to the SDK's jsonization helper.
func decodeConceptDescription(doc bson.Raw) (aastypes.IConceptDescription, error) {
	m, err := cdc.DecodeDocument(doc)
	if err != nil {
		return nil, err
	}
	cdc.EnsureModelType(m, "ConceptDescription")
	return jsonization.ConceptDescriptionFromJsonable(m)
}
