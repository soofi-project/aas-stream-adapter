package aasref

import (
	"fmt"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// GenericSubmodelElementKeyType is the abstract KeyTypes value used for a
// SubmodelElement whose concrete type is unknown (e.g. a delete whose element
// is gone and whose type was not recorded). Part 1 admits it as a key type,
// but a concrete type is preferred wherever one is available.
const GenericSubmodelElementKeyType = "SubmodelElement"

// Key is one key of an AAS Reference: a KeyTypes name and its value (an
// identifier, an idShort, or -- after a SubmodelElementList key -- the
// integer position of the list item, per AASd-128).
type Key struct {
	Type  string
	Value string
}

// ReferenceKeys returns the keys of a Reference map in order. Keys that are
// not objects or lack a string type/value are skipped. Nil when the reference
// carries no keys.
func ReferenceKeys(ref map[string]any) []Key {
	rawKeys, ok := ref["keys"].([]any)
	if !ok || len(rawKeys) == 0 {
		return nil
	}
	out := make([]Key, 0, len(rawKeys))
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		kt, _ := key["type"].(string)
		val, _ := key["value"].(string)
		if kt == "" || val == "" {
			continue
		}
		out = append(out, Key{Type: kt, Value: val})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ModelReference builds a typed ModelReference map (type + keys array) from
// keys, in the JSON shape the AAS serialisation uses.
func ModelReference(keys []Key) map[string]any {
	arr := make([]any, len(keys))
	for i, k := range keys {
		arr[i] = map[string]any{"type": k.Type, "value": k.Value}
	}
	return map[string]any{"type": "ModelReference", "keys": arr}
}

// ElementKeyType returns the KeyTypes name of a SubmodelElement's concrete
// class (e.g. "SubmodelElementCollection", "Property"). For every concrete
// SubmodelElement the ModelType name and the KeyTypes name coincide. Falls
// back to GenericSubmodelElementKeyType for a nil element or an unknown type.
func ElementKeyType(el aastypes.ISubmodelElement) string {
	if el == nil {
		return GenericSubmodelElementKeyType
	}
	return ModelTypeKeyType(el.ModelType())
}

// ModelTypeKeyType maps an SDK ModelType (also the integer model_type BaSyx Go
// stores per submodel_element row) to its KeyTypes name, falling back to
// GenericSubmodelElementKeyType for values the SDK does not know.
func ModelTypeKeyType(mt aastypes.ModelType) string {
	if s, ok := stringification.ModelTypeToString(mt); ok && s != "" {
		return s
	}
	return GenericSubmodelElementKeyType
}

// ReferenceJSON serialises an SDK Reference into its JSON-able map. Nil for a
// nil reference or one the SDK cannot serialise.
func ReferenceJSON(ref aastypes.IReference) map[string]any {
	if ref == nil {
		return nil
	}
	m, err := jsonization.ToJsonable(ref)
	if err != nil {
		return nil
	}
	return m
}

// CanonicalReference normalises a Reference map decoded from a backend (BaSyx
// JSON as stored in MongoDB or a PostgreSQL JSONB column) by round-tripping it
// through the SDK, so only the metamodel's fields survive (type, keys,
// referredSemanticId) in their canonical spelling.
//
// A map the SDK rejects but that still carries usable keys (most commonly a
// missing reference type) is rebuilt from its keys alone: the type is kept
// when present, otherwise inferred -- ExternalReference when the first key is
// a GlobalReference, ModelReference otherwise. Nil when raw is not a map or
// has no usable keys.
func CanonicalReference(raw any) map[string]any {
	m, ok := raw.(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	if ref, err := jsonization.ReferenceFromJsonable(m); err == nil {
		if out := ReferenceJSON(ref); out != nil {
			return out
		}
	}
	keys := ReferenceKeys(m)
	if len(keys) == 0 {
		return nil
	}
	refType, _ := m["type"].(string)
	if refType != "ExternalReference" && refType != "ModelReference" {
		refType = "ModelReference"
		if keys[0].Type == "GlobalReference" {
			refType = "ExternalReference"
		}
	}
	out := ModelReference(keys)
	out["type"] = refType
	if referred := CanonicalReference(m["referredSemanticId"]); referred != nil {
		out["referredSemanticId"] = referred
	}
	return out
}

// TypedModelReference builds an SDK ModelReference from keys. It fails on a
// key type Part 1 does not define, so a malformed chain surfaces where it is
// built instead of travelling to the wire unchecked. Nil keys give nil.
func TypedModelReference(keys []Key) (aastypes.IReference, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	out := make([]aastypes.IKey, len(keys))
	for i, k := range keys {
		kt, ok := stringification.KeyTypesFromString(k.Type)
		if !ok {
			return nil, fmt.Errorf("aasref: key %d: unknown key type %q", i, k.Type)
		}
		out[i] = aastypes.NewKey(kt, k.Value)
	}
	return aastypes.NewReference(aastypes.ReferenceTypesModelReference, out), nil
}

// TypedReference converts a Reference map (as decoded from a backend or
// built by ModelReference) into an SDK Reference. Nil for a nil or empty map.
func TypedReference(m map[string]any) (aastypes.IReference, error) {
	if len(m) == 0 {
		return nil, nil
	}
	ref, err := jsonization.ReferenceFromJsonable(m)
	if err != nil {
		return nil, fmt.Errorf("aasref: reference: %w", err)
	}
	return ref, nil
}

// ReferenceJSONStrict serialises an SDK Reference into its JSON-able map like
// ReferenceJSON, but reports a failure instead of returning nil, for fields
// that must not vanish silently. Nil for a nil reference.
func ReferenceJSONStrict(ref aastypes.IReference) (map[string]any, error) {
	if ref == nil {
		return nil, nil
	}
	m, err := jsonization.ToJsonable(ref)
	if err != nil {
		return nil, fmt.Errorf("aasref: serialise reference: %w", err)
	}
	return m, nil
}
