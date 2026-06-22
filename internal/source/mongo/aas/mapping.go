package aas

import (
	"errors"
	"fmt"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// mongoChangeEvent is a partial decode of the MongoDB change-stream event
// document. Only the fields used by the adapter are declared; everything
// else (updateDescription, ns, etc.) is ignored.
type mongoChangeEvent struct {
	OperationType string         `bson:"operationType"`
	FullDocument  bson.Raw       `bson:"fullDocument"`
	DocumentKey   documentKey    `bson:"documentKey"`
	ClusterTime   bson.Timestamp `bson:"clusterTime"`
	WallTime      time.Time      `bson:"wallTime"`
}

// documentKey carries the _id of the affected document.
//
// BaSyx Java stores AAS shells with the AAS id (a string, often an IRI) as
// the _id. We declare this as a string for ergonomics. Note that documentKey
// is decoded as part of the single top-level bson.Unmarshal in
// mapChangeEvent: if the _id ever turns out to be a non-string BSON type
// (e.g. an ObjectID) in some deployment, that Unmarshal call fails for
// EVERY operation type, not just delete — the adapter would stop emitting
// events entirely. See #49.
type documentKey struct {
	ID string `bson:"_id"`
}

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
	var ce mongoChangeEvent
	if err := bson.Unmarshal(raw, &ce); err != nil {
		return nil, fmt.Errorf("unmarshal change event: %w", err)
	}

	ts := ce.WallTime
	if ts.IsZero() {
		ts = time.Unix(int64(ce.ClusterTime.T), 0).UTC()
	}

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
// The document is decoded to map[string]any first because the SDK's
// jsonization helper expects a JSON-shaped map. Nested BSON documents
// (bson.D, bson.A) are recursively normalized to plain Go map/slice types,
// since bson.Unmarshal leaves them as bson.* types by default.
//
// TODO(#49): verify against real BaSyx Java MongoDB documents. BaSyx Java
// uses Spring Data MongoDB, which may wrap the AAS payload under a custom
// top-level field (e.g. "aas") and add Spring type hints (e.g. "_class").
// Adjust the extraction logic accordingly once verified.
func decodeAAS(doc bson.Raw) (aastypes.IAssetAdministrationShell, error) {
	if len(doc) == 0 {
		return nil, errors.New("fullDocument is empty")
	}
	var m map[string]any
	if err := bson.Unmarshal(doc, &m); err != nil {
		return nil, fmt.Errorf("decode to map: %w", err)
	}
	normalized := normalizeBSONValue(m).(map[string]any)
	return jsonization.AssetAdministrationShellFromJsonable(normalized)
}

// normalizeBSONValue recursively converts BSON-specific container types
// (bson.D, bson.A, bson.Raw) into plain Go map/slice types so the AAS Go
// SDK's jsonization helpers (which expect JSON-shaped maps) accept them.
//
// Primitive BSON types (string, int64, float64, bool, time.Time, ...) are
// returned as-is — they round-trip through the SDK without issue.
func normalizeBSONValue(v any) any {
	switch x := v.(type) {
	case bson.D:
		out := make(map[string]any, len(x))
		for _, e := range x {
			out[e.Key] = normalizeBSONValue(e.Value)
		}
		return out
	case bson.A:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeBSONValue(item)
		}
		return out
	case bson.Raw:
		// Nested raw document (e.g. from a bson.Raw field that was not
		// fully decoded). Re-decode recursively.
		var sub map[string]any
		if err := bson.Unmarshal(x, &sub); err != nil {
			return nil
		}
		return normalizeBSONValue(sub)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, vv := range x {
			out[k] = normalizeBSONValue(vv)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = normalizeBSONValue(item)
		}
		return out
	default:
		return v
	}
}
