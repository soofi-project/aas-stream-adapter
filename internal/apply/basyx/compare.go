package basyx

import (
	"encoding/json"
	"reflect"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// equalEntity reports whether the remote entity state (a BaSyx GET body) is
// semantically identical to the local event payload. Raw byte comparison never
// matches — BaSyx Java serialises via aas4j while the OUT path emits the Go
// SDK's canonical JSON — so both sides are round-tripped through the aas-go-sdk
// jsonization (FromJsonable → ToJsonable) and the resulting canonical jsonables
// are compared with reflect.DeepEqual. The SDK acts as the single normalisation
// authority: key order is irrelevant after unmarshalling, optional/default
// fields are normalised identically on both sides, and numbers are float64 on
// both sides.
//
// Any parse or canonicalisation error yields false (fail open): the caller
// then performs the write as usual, which is always safe.
func equalEntity(entityKind string, remote, local []byte) bool {
	r, ok := canonicalize(entityKind, remote)
	if !ok {
		return false
	}
	l, ok := canonicalize(entityKind, local)
	if !ok {
		return false
	}
	return reflect.DeepEqual(r, l)
}

// canonicalize unmarshals raw JSON and round-trips it through the SDK type
// matching entityKind, returning the canonical jsonable representation.
func canonicalize(entityKind string, raw []byte) (map[string]any, bool) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false
	}

	var (
		obj aastypes.IClass
		err error
	)
	switch entityKind {
	case EntityShell:
		obj, err = jsonization.AssetAdministrationShellFromJsonable(m)
	case EntitySubmodel:
		obj, err = jsonization.SubmodelFromJsonable(m)
	case EntityConceptDescription:
		obj, err = jsonization.ConceptDescriptionFromJsonable(m)
	case EntitySubmodelElement:
		obj, err = jsonization.SubmodelElementFromJsonable(m)
	default:
		return nil, false
	}
	if err != nil {
		return nil, false
	}

	canon, err := jsonization.ToJsonable(obj)
	if err != nil {
		return nil, false
	}
	return canon, true
}
