// Package cdc provides entity-agnostic helpers for decoding MongoDB
// change-data-capture (change-stream) events into JSON-shaped data that the
// AAS Go SDK jsonization helpers can consume.
//
// The helpers are shared by the per-entity source adapters (aas, submodel):
// from a change-stream perspective every BaSyx MongoDB backend is a collection
// of JSON documents, so the BSON decoding and normalization logic is identical
// and lives here rather than being duplicated per adapter.
package cdc

import (
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ChangeEvent is a partial decode of a MongoDB change-stream event document.
// Only the fields used by the adapters are declared; everything else
// (updateDescription, ns, etc.) is ignored.
type ChangeEvent struct {
	OperationType string   `bson:"operationType"`
	FullDocument  bson.Raw `bson:"fullDocument"`
	// DocumentKey carries the _id of the affected document.
	//
	// BaSyx Java stores entities (AAS shells, submodels) with the entity id
	// (a string, often an IRI) as the _id. We declare ID as a string for
	// ergonomics. Note that DocumentKey is decoded as part of the single
	// top-level bson.Unmarshal in DecodeChangeEvent: if the _id ever turns
	// out to be a non-string BSON type (e.g. an ObjectID) in some deployment,
	// that Unmarshal call fails for EVERY operation type, not just delete —
	// the adapter would stop emitting events entirely. See #49.
	DocumentKey struct {
		ID string `bson:"_id"`
	} `bson:"documentKey"`
	ClusterTime bson.Timestamp `bson:"clusterTime"`
	WallTime    time.Time      `bson:"wallTime"`
}

// DecodeChangeEvent decodes a raw MongoDB change-stream event (the document
// returned by ChangeStream.Decode) into a ChangeEvent via a single top-level
// bson.Unmarshal.
func DecodeChangeEvent(raw bson.Raw) (ChangeEvent, error) {
	var ce ChangeEvent
	if err := bson.Unmarshal(raw, &ce); err != nil {
		return ChangeEvent{}, fmt.Errorf("unmarshal change event: %w", err)
	}
	return ce, nil
}

// Timestamp returns the event time: WallTime when set, otherwise the cluster
// time converted from Unix seconds (UTC).
func (ce ChangeEvent) Timestamp() time.Time {
	if !ce.WallTime.IsZero() {
		return ce.WallTime
	}
	return time.Unix(int64(ce.ClusterTime.T), 0).UTC()
}

// reservedKeys are document fields the persistence layer adds that are not part
// of the AAS JSON model and that the AAS Go SDK jsonization helpers reject as
// unexpected properties. "_id" is MongoDB's mandatory primary key (always
// present in a change-stream fullDocument); "_class" is the Spring Data MongoDB
// type hint BaSyx Java writes. AAS itself uses "id", never "_id".
var reservedKeys = map[string]struct{}{
	"_id":    {},
	"_class": {},
}

// DecodeDocument converts the fullDocument of a change event (BSON) into a
// JSON-shaped map[string]any suitable for the AAS Go SDK jsonization helpers.
//
// The document is decoded to map[string]any first, then nested BSON container
// types (bson.D, bson.A) are recursively normalized to plain Go map/slice
// types, since bson.Unmarshal leaves them as bson.* types by default. Finally
// persistence-layer keys the AAS model does not know (reservedKeys: MongoDB's
// "_id", Spring Data's "_class") are stripped recursively, since the SDK
// jsonization helpers reject any unexpected property.
//
// TODO(#49): BaSyx Java may additionally wrap the AAS payload under a custom
// top-level field; only the metadata keys are handled so far. Revisit if a real
// deployment is found to nest the payload rather than store it at the root.
func DecodeDocument(doc bson.Raw) (map[string]any, error) {
	if len(doc) == 0 {
		return nil, errors.New("fullDocument is empty")
	}
	var m map[string]any
	if err := bson.Unmarshal(doc, &m); err != nil {
		return nil, fmt.Errorf("decode to map: %w", err)
	}
	normalized := NormalizeBSONValue(m).(map[string]any)
	stripReservedKeys(normalized)
	return normalized, nil
}

// stripReservedKeys recursively removes reservedKeys from m and any nested
// maps (including those inside slices), so the persistence layer's metadata
// never reaches the AAS SDK jsonization helpers.
func stripReservedKeys(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k := range reservedKeys {
			delete(x, k)
		}
		for _, vv := range x {
			stripReservedKeys(vv)
		}
	case []any:
		for _, item := range x {
			stripReservedKeys(item)
		}
	}
}

// NormalizeBSONValue recursively converts BSON-specific container types
// (bson.D, bson.A) into plain Go map/slice types so the AAS Go SDK's
// jsonization helpers (which expect JSON-shaped maps) accept them. These are
// the only container types the driver produces when decoding a document into
// map[string]any (the path used by DecodeDocument).
//
// Primitive BSON types (string, int64, float64, bool, time.Time, ...) are
// returned as-is — they round-trip through the SDK without issue.
func NormalizeBSONValue(v any) any {
	switch x := v.(type) {
	case bson.D:
		out := make(map[string]any, len(x))
		for _, e := range x {
			out[e.Key] = NormalizeBSONValue(e.Value)
		}
		return out
	case bson.A:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = NormalizeBSONValue(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, vv := range x {
			out[k] = NormalizeBSONValue(vv)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = NormalizeBSONValue(item)
		}
		return out
	default:
		return v
	}
}
