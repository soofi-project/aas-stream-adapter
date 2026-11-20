package event

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// Encode serialises e into the adapter's own storage form, and Decode reads
// it back. The PostgreSQL replica's outbox keeps events in this form between
// the transaction that derives them and the drain that publishes them, so the
// round trip has to be exact: every field a source sets, including the full
// AAS bodies, which go through the SDK's jsonization in both directions.
//
// This is a storage format, not a wire format. It is versioned by "v" so a
// row written by one adapter version is refused, not misread, by another.

const codecVersion = 1

type envelope struct {
	V    int    `json:"v"`
	Kind string `json:"kind"`
	Type int    `json:"type"`
	// Timestamp in RFC 3339 with nanoseconds; Go's time marshalling keeps
	// the instant and the offset.
	Timestamp time.Time `json:"ts"`

	Submodel           json.RawMessage `json:"submodel,omitempty"`
	SubmodelID         string          `json:"submodelId,omitempty"`
	Element            json.RawMessage `json:"element,omitempty"`
	ElementIDShortPath string          `json:"elementPath,omitempty"`
	PriorElement       json.RawMessage `json:"priorElement,omitempty"`
	ElementKeyType     string          `json:"elementKeyType,omitempty"`

	AAS              json.RawMessage `json:"aas,omitempty"`
	SubmodelRef      json.RawMessage `json:"submodelRef,omitempty"`
	AssetInformation json.RawMessage `json:"assetInformation,omitempty"`

	ConceptDescription json.RawMessage `json:"cd,omitempty"`

	SourceReference      map[string]any `json:"sourceReference,omitempty"`
	ObservableOverride   map[string]any `json:"observableOverride,omitempty"`
	SourceSemanticID     map[string]any `json:"sourceSemanticId,omitempty"`
	ObservableSemanticID map[string]any `json:"observableSemanticId,omitempty"`
}

const (
	kindSubmodel = "submodel"
	kindAAS      = "aas"
	kindCD       = "cd"
)

// Encode serialises e.
func Encode(e Event) ([]byte, error) {
	env := envelope{V: codecVersion}
	var err error
	switch ev := e.(type) {
	case *SubmodelEvent:
		env.Kind, env.Type, env.Timestamp = kindSubmodel, int(ev.Type), ev.Timestamp
		env.SubmodelID, env.ElementIDShortPath, env.ElementKeyType = ev.SubmodelID, ev.ElementIDShortPath, ev.ElementKeyType
		env.SourceReference, env.ObservableOverride = ev.SourceReference, ev.ObservableOverride
		env.SourceSemanticID, env.ObservableSemanticID = ev.SourceSemanticID, ev.ObservableSemanticID
		if env.Submodel, err = encodeClass(ev.Submodel); err != nil {
			return nil, err
		}
		if env.Element, err = encodeClass(ev.Element); err != nil {
			return nil, err
		}
		if env.PriorElement, err = encodeClass(ev.PriorElement); err != nil {
			return nil, err
		}
	case *AasEvent:
		env.Kind, env.Type, env.Timestamp = kindAAS, int(ev.Type), ev.Timestamp
		env.SourceReference, env.SourceSemanticID = ev.SourceReference, ev.SourceSemanticID
		if env.AAS, err = encodeClass(ev.AAS); err != nil {
			return nil, err
		}
		if env.SubmodelRef, err = encodeClass(ev.SubmodelRef); err != nil {
			return nil, err
		}
		if env.AssetInformation, err = encodeClass(ev.AssetInformation); err != nil {
			return nil, err
		}
	case *ConceptDescriptionEvent:
		env.Kind, env.Type, env.Timestamp = kindCD, int(ev.Type), ev.Timestamp
		env.SourceReference, env.SourceSemanticID = ev.SourceReference, ev.SourceSemanticID
		if env.ConceptDescription, err = encodeClass(ev.ConceptDescription); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("event: encode: unsupported event type %T", e)
	}
	return json.Marshal(env)
}

// Decode reads an event written by Encode.
func Decode(b []byte) (Event, error) {
	var env envelope
	if err := json.Unmarshal(b, &env); err != nil {
		return nil, fmt.Errorf("event: decode: %w", err)
	}
	if env.V != codecVersion {
		return nil, fmt.Errorf("event: decode: storage version %d, this adapter reads %d", env.V, codecVersion)
	}
	switch env.Kind {
	case kindSubmodel:
		ev := &SubmodelEvent{
			Type: SubmodelEventType(env.Type), Timestamp: env.Timestamp,
			SubmodelID: env.SubmodelID, ElementIDShortPath: env.ElementIDShortPath, ElementKeyType: env.ElementKeyType,
			SourceReference: env.SourceReference, ObservableOverride: env.ObservableOverride,
			SourceSemanticID: env.SourceSemanticID, ObservableSemanticID: env.ObservableSemanticID,
		}
		var err error
		if ev.Submodel, err = decodeClass(env.Submodel, jsonization.SubmodelFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode submodel: %w", err)
		}
		if ev.Element, err = decodeClass(env.Element, jsonization.SubmodelElementFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode element: %w", err)
		}
		if ev.PriorElement, err = decodeClass(env.PriorElement, jsonization.SubmodelElementFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode prior element: %w", err)
		}
		return ev, nil
	case kindAAS:
		ev := &AasEvent{
			Type: AasEventType(env.Type), Timestamp: env.Timestamp,
			SourceReference: env.SourceReference, SourceSemanticID: env.SourceSemanticID,
		}
		var err error
		if ev.AAS, err = decodeClass(env.AAS, jsonization.AssetAdministrationShellFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode shell: %w", err)
		}
		if ev.SubmodelRef, err = decodeClass(env.SubmodelRef, jsonization.ReferenceFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode submodel reference: %w", err)
		}
		if ev.AssetInformation, err = decodeClass(env.AssetInformation, jsonization.AssetInformationFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode asset information: %w", err)
		}
		return ev, nil
	case kindCD:
		ev := &ConceptDescriptionEvent{
			Type: ConceptDescriptionEventType(env.Type), Timestamp: env.Timestamp,
			SourceReference: env.SourceReference, SourceSemanticID: env.SourceSemanticID,
		}
		var err error
		if ev.ConceptDescription, err = decodeClass(env.ConceptDescription, jsonization.ConceptDescriptionFromJsonable); err != nil {
			return nil, fmt.Errorf("event: decode concept description: %w", err)
		}
		return ev, nil
	default:
		return nil, fmt.Errorf("event: decode: unknown kind %q", env.Kind)
	}
}

// encodeClass jsonizes an SDK object; a nil interface (or a typed nil) is
// encoded as absent.
func encodeClass(c aastypes.IClass) (json.RawMessage, error) {
	if isNil(c) {
		return nil, nil
	}
	m, err := jsonization.ToJsonable(c)
	if err != nil {
		return nil, fmt.Errorf("event: encode %T: %w", c, err)
	}
	return json.Marshal(m)
}

func decodeClass[T any](raw json.RawMessage, from func(jsonable any) (T, error)) (T, error) {
	var zero T
	if len(raw) == 0 {
		return zero, nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return zero, err
	}
	t, err := from(v)
	if err != nil {
		return zero, err
	}
	return t, nil
}

// isNil also catches a typed nil pointer held in the interface.
func isNil(c aastypes.IClass) bool {
	if c == nil {
		return true
	}
	v := reflect.ValueOf(c)
	return v.Kind() == reflect.Pointer && v.IsNil()
}
