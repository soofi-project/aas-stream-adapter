package aas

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
// operations that do not map to an AAS lifecycle event (drop, invalidate,
// dropDatabase, rename).
//
// Mapping (see task #11):
//
//   - insert  → AasCreated
//   - delete  → AasDeleted
//   - update  → AasUpdated
//   - replace → AasUpdated
//   - other   → nil
//
// Differential events (SM_REF_ADDED / SM_REF_DELETED / ASSET_INFORMATION_SET)
// are intentionally not emitted here (see package doc).
func mapChangeEvent(raw bson.Raw) (event.Event, error) {
	ce, err := cdc.DecodeChangeEvent(raw)
	if err != nil {
		return nil, err
	}

	ts := ce.Timestamp()

	switch ce.OperationType {
	case "insert":
		aas, err := decodeAAS(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for insert: %w", err)
		}
		return &event.AasEvent{
			Type:      event.AasCreated,
			AAS:       aas,
			Timestamp: ts,
		}, nil

	case "delete":
		// For deletes MongoDB does not provide fullDocument. We synthesise
		// a minimal AAS carrying only the id so downstream consumers can
		// identify which shell was removed.
		return &event.AasEvent{
			Type:      event.AasDeleted,
			AAS:       aastypes.NewAssetAdministrationShell(ce.DocumentKey.ID, nil),
			Timestamp: ts,
		}, nil

	case "update", "replace":
		aas, err := decodeAAS(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for %s: %w", ce.OperationType, err)
		}
		return &event.AasEvent{
			Type:      event.AasUpdated,
			AAS:       aas,
			Timestamp: ts,
		}, nil

	default:
		// drop, dropDatabase, invalidate, rename → not AAS lifecycle events.
		return nil, nil
	}
}

// decodeAAS converts the fullDocument of a change event (BSON) into an
// IAssetAdministrationShell via the AAS Go SDK jsonization helper.
//
// The BSON-to-JSON-shaped-map decoding is delegated to cdc.DecodeDocument; the
// resulting map is then handed to the SDK's jsonization helper.
func decodeAAS(doc bson.Raw) (aastypes.IAssetAdministrationShell, error) {
	m, err := cdc.DecodeDocument(doc)
	if err != nil {
		return nil, err
	}
	cdc.EnsureModelType(m, "AssetAdministrationShell")
	return jsonization.AssetAdministrationShellFromJsonable(m)
}
