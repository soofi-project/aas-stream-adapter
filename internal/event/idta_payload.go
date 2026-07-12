package event

import "time"

// IDTAEventPayload is the external wire-format payload published to message
// brokers, aligned with the IDTA whitepaper "Events on the Asset Administration
// Shell" (May 2025).
//
// The internal event types (AasEvent, SubmodelEvent, ConceptDescriptionEvent)
// are the adapter-internal representation. The IDTAEventPayload is produced
// from them by the EventPayload mapper (story #40) using the change-type IRI
// constants defined in semantic_ids.go.
//
// Reference (behind login):
//
//	https://industrialdigitaltwin.org/en/content/digital-twin/
type IDTAEventPayload struct {
	// Source is a typed Reference (type + keys array, like
	// ObservableReference) to the BasicEventElement (subscription
	// definition), not the changed element. Omitted when no EventElement
	// exists (DB-mirror case) or its idShort path is unknown.
	Source map[string]any `json:"source,omitempty"`

	// SourceSemanticID carries the change-type IRI (create/update/delete),
	// i.e. the HasSemantics of the EventElement. Always set, even when
	// Source is empty.
	SourceSemanticID string `json:"sourceSemanticId,omitempty"`

	// ObservableReference is the Reference to the actually changed AAS
	// element ("the actual new fact"). Serialised as a typed AAS Reference
	// (type + keys array) so downstream consumers can disambiguate the
	// entity type (AAS, Submodel, SubmodelElement, ConceptDescription)
	// without relying on URL path heuristics (#94).
	ObservableReference map[string]any `json:"observableReference"`

	// ObservableSemanticID carries the semantic ID of the element
	// ObservableReference points at (not the change type). Set by
	// the observable-perspective translation stage from the registration's
	// observed reference (#120); empty in change mode and passthrough, where
	// the changed element's own semanticId lives in Payload.
	ObservableSemanticID string `json:"observableSemanticId,omitempty"`

	// Topic names the logical topic the event belongs to. Broker-specific
	// routing may override or extend this.
	Topic string `json:"topic,omitempty"`

	// SubjectID identifies the actor that triggered the change, if known.
	SubjectID string `json:"subjectId,omitempty"`

	// Timestamp is the time the change was observed. JSON-encoded as
	// RFC3339 (Go time.RFC3339Nano).
	Timestamp time.Time `json:"timestamp"`

	// Payload is the JSON-able representation (map[string]interface{}) of the
	// AAS object affected by the change, as produced by the aas-go-sdk
	// jsonization helper. Nil for deletes, which carry no full document.
	//
	// Kept untyped (rather than pre-marshaled []byte) so the json encoder
	// embeds it natively in a single pass — avoiding both a redundant
	// marshal/unmarshal round-trip and the Base64 wrapping encoding/json
	// applies to []byte fields. The json+blob encoder marshals and base64-
	// encodes it separately. See
	// docs/knowledge/findings/mongodb/payload-wire-encoding.md.
	Payload any `json:"payload,omitempty"`
}
