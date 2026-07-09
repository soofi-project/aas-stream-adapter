package basyx

import (
	"encoding/json"
	"fmt"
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
// A non-nil error is returned when a side could not be canonicalised — the
// caller can surface it, since a remote body the SDK rejects means suppression
// silently never fires (indistinguishable from a genuine mismatch otherwise).
func equalEntity(entityKind string, remote, local []byte) (bool, error) {
	r, err := canonicalize(entityKind, remote)
	if err != nil {
		return false, fmt.Errorf("remote state: %w", err)
	}
	l, err := canonicalize(entityKind, local)
	if err != nil {
		return false, fmt.Errorf("event payload: %w", err)
	}
	return reflect.DeepEqual(r, l), nil
}

// canonicalize unmarshals raw JSON and round-trips it through the SDK type
// matching entityKind, returning the canonical jsonable representation.
func canonicalize(entityKind string, raw []byte) (map[string]any, error) {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("unmarshal: %w", err)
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
		return nil, fmt.Errorf("unknown entity kind %q", entityKind)
	}
	if err != nil {
		return nil, fmt.Errorf("sdk parse %s: %w", entityKind, err)
	}

	canon, err := jsonization.ToJsonable(obj)
	if err != nil {
		return nil, fmt.Errorf("sdk jsonize %s: %w", entityKind, err)
	}
	return canon, nil
}
