package event

import (
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// SubmodelEventType enumerates the changes the adapter can observe on a
// Submodel repository.
type SubmodelEventType int

const (
	// SmCreated is emitted when a new Submodel is inserted.
	SmCreated SubmodelEventType = iota
	// SmUpdated is emitted when an existing Submodel is modified,
	// excluding the more specific cases below.
	SmUpdated
	// SmDeleted is emitted when a Submodel is removed.
	SmDeleted
	// SmeCreated is emitted when a SubmodelElement is added to a Submodel.
	SmeCreated
	// SmeUpdated is emitted when a SubmodelElement of a Submodel is modified.
	SmeUpdated
	// SmeDeleted is emitted when a SubmodelElement is removed from a Submodel.
	SmeDeleted
)

// String returns the stable wire-name of the event type.
func (t SubmodelEventType) String() string {
	switch t {
	case SmCreated:
		return "SM_CREATED"
	case SmUpdated:
		return "SM_UPDATED"
	case SmDeleted:
		return "SM_DELETED"
	case SmeCreated:
		return "SME_CREATED"
	case SmeUpdated:
		return "SME_UPDATED"
	case SmeDeleted:
		return "SME_DELETED"
	default:
		return "SM_UNKNOWN"
	}
}

// SubmodelEvent represents a change observed on a Submodel repository.
//
// Depending on Type the relevant payload fields differ:
//   - SmCreated, SmUpdated, SmDeleted: Submodel carries the affected Submodel.
//   - SmeCreated, SmeUpdated, SmeDeleted: SubmodelID identifies the parent
//     Submodel and Element the affected SubmodelElement. For SmeDeleted the
//     element no longer exists, so Element is nil and ElementIDShortPath
//     carries its idShort path within the Submodel instead — without it a
//     deleted element would be indistinguishable from a deleted Submodel on
//     the wire.
type SubmodelEvent struct {
	Type               SubmodelEventType
	Submodel           aastypes.ISubmodel
	SubmodelID         string
	Element            aastypes.ISubmodelElement
	ElementIDShortPath string
	Timestamp          time.Time

	// PriorElement is the element as it was before the change. Only deletes
	// carry it, and only where the source has a pre-image; it never becomes
	// payload (deletes are payload-less) but supplies the deleted element's
	// key type and semanticId to the wire references.
	PriorElement aastypes.ISubmodelElement

	// PriorSubmodel is the whole submodel as it was before the change. Only
	// an SmUpdated or SmDeleted carries it, and only where the source read
	// the pre-commit state (the PostgreSQL replica, for the bridge): the
	// bridge's SME expansion diffs an update against it instead of its own
	// snapshot, which is empty after a start, and the bridge routes a delete
	// from the BasicEventElements it declares. It never becomes
	// payload or reaches the wire.
	PriorSubmodel aastypes.ISubmodel

	// ElementKeyType is the concrete key type of the changed element when
	// neither Element nor PriorElement is available but the source knows the
	// type anyway (PostgreSQL deletes read it from the WAL tuple).
	ElementKeyType string

	// AncestorKeyTypes holds the concrete key types of the changed element's
	// ancestors, outermost first, one per segment of ElementIDShortPath but
	// the last ("SubmodelElementCollection" for "SMC_1.Prop_1"). The path
	// alone types an ancestor only as the abstract "SubmodelElement"; a
	// source that knows the ancestors sets this, and the reference keys use
	// it. Nil for a top-level element or when unknown.
	AncestorKeyTypes []string
}

// ChangeType implements Event.
func (e *SubmodelEvent) ChangeType() string { return e.Type.String() }

// OccurredAt implements Event.
func (e *SubmodelEvent) OccurredAt() time.Time { return e.Timestamp }
