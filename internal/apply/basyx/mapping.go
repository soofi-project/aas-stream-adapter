package basyx

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// Change kinds carried on Operation (the seam for #81 idempotent apply and
// #82 echo suppression).
const (
	ChangeCreated = "created"
	ChangeUpdated = "updated"
	ChangeDeleted = "deleted"
)

// Entity kinds carried on Operation.
const (
	EntityShell              = "shell"
	EntitySubmodel           = "submodel"
	EntityConceptDescription = "concept-description"
	EntitySubmodelElement    = "submodel-element"
)

// Operation is one BaSyx REST call derived from an IDTA event. Method, Path
// and Body fully describe the HTTP request; ChangeKind, EntityKind and ID
// describe the change semantically for downstream layers (#81/#82).
type Operation struct {
	Method string
	Path   string
	// Body is the JSON request body; nil for deletes.
	Body []byte

	ChangeKind string
	EntityKind string
	// ID identifies the changed entity: the AAS/Submodel/ConceptDescription
	// identifier, or "smID/idShortPath" for a SubmodelElement.
	ID string
}

// MapOperation maps an IDTA wire payload to the BaSyx REST operation that
// re-applies the change — the inverse of event.ToIDTAPayload. sem supplies
// the change-type IRIs matched against SourceSemanticID. Events that cannot
// be mapped return an error wrapping ErrSkip.
//
// Mapping table (entity × change):
//
//	AAS/SM/CD:  created → POST /{collection}   updated → PUT /{collection}/{b64(id)}   deleted → DELETE /{collection}/{b64(id)}
//	SME:        created/updated → PUT SME path (upsert)                                deleted → DELETE SME path
//
// SubmodelElement creates use PUT rather than POST-on-the-parent: the
// observable reference names the element itself, and PUT-as-upsert avoids
// parent-path arithmetic (and is the seam for #86 differential SME events).
func MapOperation(p event.IDTAEventPayload, sem event.ChangeTypeSemantics) (Operation, error) {
	var change string
	switch p.SourceSemanticID {
	case sem.Created:
		change = ChangeCreated
	case sem.Updated:
		change = ChangeUpdated
	case sem.Deleted:
		change = ChangeDeleted
	default:
		return Operation{}, fmt.Errorf("%w: unknown change-type semanticId %q", ErrSkip, p.SourceSemanticID)
	}

	keys := referenceKeys(p.ObservableReference)
	if len(keys) == 0 {
		return Operation{}, fmt.Errorf("%w: observableReference has no usable keys", ErrSkip)
	}

	var body []byte
	if change != ChangeDeleted {
		if p.Payload == nil {
			return Operation{}, fmt.Errorf("%w: %s event without payload", ErrSkip, change)
		}
		var err error
		if body, err = json.Marshal(p.Payload); err != nil {
			return Operation{}, fmt.Errorf("%w: marshal payload: %v", ErrSkip, err)
		}
	}

	// SubmodelElement route: [{Submodel,smID},{SubmodelElement|...,...}...].
	if len(keys) > 1 && keys[0].typ == "Submodel" {
		idShortPath := aasref.ExtractObservedPath(p.ObservableReference)
		if idShortPath == "" {
			return Operation{}, fmt.Errorf("%w: submodel-element reference without idShort path", ErrSkip)
		}
		op := Operation{
			Path:       SubmodelElementPath(keys[0].value, idShortPath),
			Body:       body,
			ChangeKind: change,
			EntityKind: EntitySubmodelElement,
			ID:         keys[0].value + "/" + idShortPath,
		}
		// Create is an upsert PUT, same as update (see mapping table above).
		if change == ChangeDeleted {
			op.Method = http.MethodDelete
		} else {
			op.Method = http.MethodPut
		}
		return op, nil
	}

	if len(keys) > 1 {
		return Operation{}, fmt.Errorf("%w: unroutable multi-key observableReference rooted at %q", ErrSkip, keys[0].typ)
	}

	var collection, entity string
	switch keys[0].typ {
	case "AssetAdministrationShell":
		collection, entity = ShellsCollection, EntityShell
	case "Submodel":
		collection, entity = SubmodelsCollection, EntitySubmodel
	case "ConceptDescription":
		collection, entity = ConceptDescriptionsCollection, EntityConceptDescription
	default:
		return Operation{}, fmt.Errorf("%w: unroutable observableReference key type %q", ErrSkip, keys[0].typ)
	}

	op := Operation{
		Body:       body,
		ChangeKind: change,
		EntityKind: entity,
		ID:         keys[0].value,
	}
	switch change {
	case ChangeCreated:
		op.Method, op.Path = http.MethodPost, collection
	case ChangeUpdated:
		op.Method, op.Path = http.MethodPut, collection+"/"+EncodeID(keys[0].value)
	case ChangeDeleted:
		op.Method, op.Path = http.MethodDelete, collection+"/"+EncodeID(keys[0].value)
	}
	return op, nil
}

// refKey is one decoded key of an AAS Reference map.
type refKey struct {
	typ   string
	value string
}

// referenceKeys decodes the keys array of a Reference map (shape per #94, see
// event.modelReference), skipping malformed or empty entries.
func referenceKeys(ref map[string]any) []refKey {
	rawKeys, ok := ref["keys"].([]any)
	if !ok {
		return nil
	}
	keys := make([]refKey, 0, len(rawKeys))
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
		keys = append(keys, refKey{typ: kt, value: val})
	}
	return keys
}
