package event

import (
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// ConceptDescriptionEventType enumerates the changes the adapter can observe
// on a ConceptDescription repository.
type ConceptDescriptionEventType int

const (
	// CdCreated is emitted when a new ConceptDescription is inserted.
	CdCreated ConceptDescriptionEventType = iota
	// CdUpdated is emitted when an existing ConceptDescription is modified.
	CdUpdated
	// CdDeleted is emitted when a ConceptDescription is removed.
	CdDeleted
)

// String returns the stable wire-name of the event type.
func (t ConceptDescriptionEventType) String() string {
	switch t {
	case CdCreated:
		return "CD_CREATED"
	case CdUpdated:
		return "CD_UPDATED"
	case CdDeleted:
		return "CD_DELETED"
	default:
		return "CD_UNKNOWN"
	}
}

// ConceptDescriptionEvent represents a change observed on a ConceptDescription
// repository.
type ConceptDescriptionEvent struct {
	Type               ConceptDescriptionEventType
	ConceptDescription aastypes.IConceptDescription
	Timestamp          time.Time

	// SourceReference, when set, is emitted as the payload's `source` — a
	// typed Reference to the BasicEventElement whose registration matched
	// this event. Mirrors AasEvent.SourceReference / SubmodelEvent.SourceReference.
	SourceReference map[string]any

	// SourceSemanticID, when set, is emitted as the payload's
	// `sourceSemanticId` (the matched BasicEventElement's own semanticId).
	SourceSemanticID map[string]any
}

// ChangeType implements Event.
func (e *ConceptDescriptionEvent) ChangeType() string { return e.Type.String() }

// OccurredAt implements Event.
func (e *ConceptDescriptionEvent) OccurredAt() time.Time { return e.Timestamp }
