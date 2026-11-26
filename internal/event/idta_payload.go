package event

import (
	"encoding/json"
	"time"
)

// IDTAEventPayload is the external wire-format payload published to message
// brokers, aligned with the IDTA whitepaper "Events on the Asset Administration
// Shell" (May 2025).
//
// The internal event types (AasEvent, SubmodelEvent, ConceptDescriptionEvent)
// are the adapter-internal representation. The IDTAEventPayload is produced
// from them by the EventPayload mapper using the change-type IRI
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

	// SourceSemanticID is the BasicEventElement's own semanticId, copied
	// verbatim as a Reference (Part 1: "semanticId of the source event
	// element, if available"). Omitted when the BEE has none and in the
	// passthrough case, where no BEE exists. The change type travels in
	// ChangeType; the two agree whenever the BEE's semanticId is itself a
	// recognised change-type IRI, because such a BEE only receives that kind.
	SourceSemanticID map[string]any `json:"sourceSemanticId,omitempty"`

	// ChangeType names what happened -- create, update or delete -- as an IRI
	// from the platform's fixed vocabulary (ChangeTypeSemantics). Adapter
	// extension: EventPayload has no field for the change type, and Part 1
	// gives the BasicEventElement no attribute to select one, so every BEE
	// reports all changes of its observed element and a consumer filters on
	// this field. Always set by the mappers.
	ChangeType string `json:"changeType,omitempty"`

	// ObservableReference is the Reference to the actually changed AAS
	// element ("the actual new fact"): a typed ModelReference with one key
	// per hierarchy level and the concrete key type of each level, so
	// consumers can tell the entity type (AAS, Submodel, the
	// SubmodelElement's class, ConceptDescription) without URL heuristics.
	ObservableReference map[string]any `json:"observableReference"`

	// ObservableSemanticID is the semanticId, as a Reference, of the element
	// ObservableReference names: the changed element in change perspective
	// and passthrough, the observed element in observable perspective.
	// Omitted when that element has none or is not known (e.g. a delete
	// without a pre-image).
	ObservableSemanticID map[string]any `json:"observableSemanticId,omitempty"`

	// Topic is the topic the publisher delivers the event to: the matched
	// BasicEventElement's messageTopic, else the sink's configured default
	// (Part 1 MessageTopicType; the Discussion Paper equates it with
	// messageTopic). Empty for the HTTP sink, which posts to one fixed
	// endpoint and has no topic.
	Topic string `json:"topic,omitempty"`

	// SubjectID is the Reference to the subject that initiated the change
	// (Part 1 types it as Reference). The database logs the sources read do
	// not record one, so the adapter leaves it unset; the field exists so a
	// received payload that carries one decodes.
	SubjectID map[string]any `json:"subjectId,omitempty"`

	// CommitID is the change's unique identifier in the database log (MongoDB
	// clusterTime, PostgreSQL commit LSN), shared by every event a single
	// commit produced. A consumer can group the events of one commit by this
	// value and, because it is derived from the log position rather than
	// generated at publication time, a re-processed transaction yields the
	// same identifier (stable across a replay). Set by database sources for
	// every event they publish; empty on paths without a commit (inbound
	// mirror).
	CommitID string `json:"commitId,omitempty"`

	// Timestamp is the time the change was committed (Event.OccurredAt), in
	// UTC as Part 1's DateTimeUtc requires. JSON-encoded as RFC 3339
	// (Go time.RFC3339Nano) with the "Z" suffix.
	Timestamp time.Time `json:"timestamp"`

	// Payload is the JSON-able representation (map[string]interface{}) of the
	// AAS object affected by the change, as produced by the aas-go-sdk
	// jsonization helper. Nil for deletes, which carry no full document.
	//
	// Kept untyped (rather than pre-marshaled []byte) so the json encoder
	// embeds it natively in a single pass — avoiding both a redundant
	// marshal/unmarshal round-trip and the Base64 wrapping encoding/json
	// applies to []byte fields. The json+blob encoder marshals and base64-
	// encodes it separately.
	Payload any `json:"payload,omitempty"`
}

// UnmarshalJSON decodes the wire shape and also accepts records written before
// the change type got its own field, in which sourceSemanticId was a plain
// string carrying the change-type IRI. Such a string is read as ChangeType (an
// explicit changeType wins), so a replayed retained topic or an older producer
// still reaches the IN path instead of failing to decode.
func (p *IDTAEventPayload) UnmarshalJSON(data []byte) error {
	type plain IDTAEventPayload
	var aux struct {
		plain
		SourceSemanticID json.RawMessage `json:"sourceSemanticId,omitempty"`
		SubjectID        json.RawMessage `json:"subjectId,omitempty"`
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*p = IDTAEventPayload(aux.plain)
	p.SourceSemanticID = nil
	if err := p.decodeSubjectID(aux.SubjectID); err != nil {
		return err
	}
	raw := aux.SourceSemanticID
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if raw[0] == '"' {
		var legacy string
		if err := json.Unmarshal(raw, &legacy); err != nil {
			return err
		}
		if p.ChangeType == "" {
			p.ChangeType = legacy
		}
		return nil
	}
	return json.Unmarshal(raw, &p.SourceSemanticID)
}

// decodeSubjectID reads subjectId as the Reference Part 1 types it, and also
// accepts the plain identifier string earlier producers wrote, which it reads
// as an ExternalReference with one GlobalReference key, so such a payload
// still reaches the IN path instead of failing to decode.
func (p *IDTAEventPayload) decodeSubjectID(raw json.RawMessage) error {
	p.SubjectID = nil
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if raw[0] == '"' {
		var id string
		if err := json.Unmarshal(raw, &id); err != nil {
			return err
		}
		if id != "" {
			p.SubjectID = map[string]any{
				"type": "ExternalReference",
				"keys": []any{map[string]any{"type": "GlobalReference", "value": id}},
			}
		}
		return nil
	}
	return json.Unmarshal(raw, &p.SubjectID)
}
