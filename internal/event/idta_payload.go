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
	// Source is a Reference to the source of the event — typically the
	// element that was changed (e.g. the AAS, Submodel, or SubmodelElement).
	Source string `json:"source"`

	// SourceSemanticID carries the semantic ID of the source element, if any.
	// Encoded as a serialised Reference (JSON) per the IDTA whitepaper.
	SourceSemanticID string `json:"sourceSemanticID,omitempty"`

	// ObservableReference is the Reference of the observable that triggered
	// the event. For CRUD events this is typically identical to Source.
	ObservableReference string `json:"observableReference"`

	// ObservableSemanticID carries the semantic ID of the observable, if any.
	// Encoded as a serialised Reference (JSON) per the IDTA whitepaper.
	ObservableSemanticID string `json:"observableSemanticID,omitempty"`

	// Topic names the logical topic the event belongs to. Broker-specific
	// routing may override or extend this.
	Topic string `json:"topic,omitempty"`

	// SubjectID identifies the actor that triggered the change, if known.
	SubjectID string `json:"subjectID,omitempty"`

	// Timestamp is the time the change was observed. JSON-encoded as
	// RFC3339 (Go time.RFC3339Nano).
	Timestamp time.Time `json:"timestamp"`

	// Payload is the serialised AAS object affected by the change. The
	// encoding matches the adapter's configured payload encoding (#25),
	// JSON by default.
	Payload []byte `json:"payload"`
}
