package submodel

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
// operations that do not map to a Submodel lifecycle event (drop, invalidate,
// dropDatabase, rename).
//
// Mapping (see task #57):
//
//   - insert  → SmCreated
//   - delete  → SmDeleted
//   - update  → SmUpdated
//   - replace → SmUpdated
//   - other   → nil
//
// SubmodelElement-level differential events (SME_CREATED / SME_UPDATED /
// SME_DELETED) are intentionally not emitted here; they are deferred (cf. the
// AAS adapter's deferral of SM_REF_* events, tracked under #86).
func mapChangeEvent(raw bson.Raw) (event.Event, error) {
	ce, err := cdc.DecodeChangeEvent(raw)
	if err != nil {
		return nil, err
	}

	ts := ce.Timestamp()

	switch ce.OperationType {
	case "insert":
		sm, err := decodeSubmodel(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for insert: %w", err)
		}
		return &event.SubmodelEvent{
			Type:      event.SmCreated,
			Submodel:  sm,
			Timestamp: ts,
		}, nil

	case "delete":
		// For deletes MongoDB does not provide fullDocument. We synthesise a
		// minimal Submodel carrying only the id so downstream consumers can
		// identify which submodel was removed.
		return &event.SubmodelEvent{
			Type:      event.SmDeleted,
			Submodel:  aastypes.NewSubmodel(ce.DocumentKey.ID),
			Timestamp: ts,
		}, nil

	case "update", "replace":
		sm, err := decodeSubmodel(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for %s: %w", ce.OperationType, err)
		}
		return &event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  sm,
			Timestamp: ts,
		}, nil

	default:
		// drop, dropDatabase, invalidate, rename → not Submodel lifecycle events.
		return nil, nil
	}
}

// decodeSubmodel converts the fullDocument of a change event (BSON) into an
// ISubmodel via the AAS Go SDK jsonization helper.
//
// The BSON-to-JSON-shaped-map decoding is delegated to cdc.DecodeDocument; the
// resulting map is then handed to the SDK's jsonization helper.
func decodeSubmodel(doc bson.Raw) (aastypes.ISubmodel, error) {
	m, err := cdc.DecodeDocument(doc)
	if err != nil {
		return nil, err
	}
	cdc.EnsureModelType(m, "Submodel")
	return jsonization.SubmodelFromJsonable(m)
}
