package aasref

import (
	"encoding/json"
	"strings"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// referenceKeyForm is the serialised shape of a reference key: the reference
// type and its keys in order, each as a [type, value] pair.
type referenceKeyForm struct {
	Type string      `json:"type"`
	Keys [][2]string `json:"keys"`
}

// ReferenceKey returns a canonical string identity of a Reference, for
// comparing references by value, e.g. a BasicEventElement's messageBroker
// against the references a sink is configured for.
//
// raw is a Reference map as decoded from a backend or built by ReferenceJSON,
// or a plain string, which is read as an ExternalReference with one
// GlobalReference key (some backends store a bare broker identifier). The
// reference is normalised with CanonicalReference first, and the key covers
// the reference type and every key's type and value in order. It ignores
// referredSemanticId, which describes the target but does not identify it.
//
// The key is collision-free: unlike joining the key values with "/", it keeps
// the key boundaries, so ModelReference[Submodel "https://x/sm/infra",
// SubmodelElementCollection "Kafka"] and ModelReference[Submodel
// "https://x/sm", SubmodelElementCollection "infra/Kafka"] stay distinct,
// although AAS identifiers are usually URLs. "" when raw is nil, empty or has
// no usable keys.
//
// Inputs Part 1 does not allow are normalised as CanonicalReference does,
// not rejected: a key with an empty type or value is skipped, and a missing
// or unknown reference type is inferred from the first key.
func ReferenceKey(raw any) string {
	if s, ok := raw.(string); ok {
		if s == "" {
			return ""
		}
		raw = map[string]any{
			"type": "ExternalReference",
			"keys": []any{map[string]any{"type": "GlobalReference", "value": s}},
		}
	}
	ref := CanonicalReference(raw)
	keys := ReferenceKeys(ref)
	if len(keys) == 0 {
		return ""
	}
	refType, _ := ref["type"].(string)
	form := referenceKeyForm{Type: refType, Keys: make([][2]string, len(keys))}
	for i, k := range keys {
		form.Keys[i] = [2]string{k.Type, k.Value}
	}
	b, err := json.Marshal(form)
	if err != nil {
		return ""
	}
	return string(b)
}

// ReferenceKeyFromSDK is ReferenceKey for an SDK Reference. "" for nil.
func ReferenceKeyFromSDK(ref aastypes.IReference) string {
	if ref == nil {
		return ""
	}
	return ReferenceKey(ReferenceJSON(ref))
}

// DescribeReferenceKey renders a key from ReferenceKey for log messages, e.g.
// `ModelReference(Submodel=https://x/sm/infra, SubmodelElementCollection=Kafka)`.
// A string that is not such a key is returned unchanged.
func DescribeReferenceKey(key string) string {
	var form referenceKeyForm
	if err := json.Unmarshal([]byte(key), &form); err != nil || len(form.Keys) == 0 {
		return key
	}
	parts := make([]string, len(form.Keys))
	for i, k := range form.Keys {
		parts[i] = k[0] + "=" + k[1]
	}
	return form.Type + "(" + strings.Join(parts, ", ") + ")"
}
