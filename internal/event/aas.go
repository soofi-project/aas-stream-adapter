package event

import (
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// AasEventType enumerates the changes the adapter can observe on an
// AssetAdministrationShell repository.
type AasEventType int

const (
	// AasCreated is emitted when a new AAS is inserted.
	AasCreated AasEventType = iota
	// AasUpdated is emitted when an existing AAS is modified,
	// excluding the more specific cases below.
	AasUpdated
	// AasDeleted is emitted when an AAS is removed.
	AasDeleted
	// SmRefAdded is emitted when a Submodel reference is added to an AAS.
	SmRefAdded
	// SmRefDeleted is emitted when a Submodel reference is removed from an AAS.
	SmRefDeleted
	// AssetInformationSet is emitted when the AssetInformation block of an
	// AAS is set or replaced.
	AssetInformationSet
)

// String returns the stable wire-name of the event type.
func (t AasEventType) String() string {
	switch t {
	case AasCreated:
		return "AAS_CREATED"
	case AasUpdated:
		return "AAS_UPDATED"
	case AasDeleted:
		return "AAS_DELETED"
	case SmRefAdded:
		return "SM_REF_ADDED"
	case SmRefDeleted:
		return "SM_REF_DELETED"
	case AssetInformationSet:
		return "ASSET_INFORMATION_SET"
	default:
		return "AAS_UNKNOWN"
	}
}

// AasEvent represents a change observed on an AAS repository.
//
// Depending on Type the relevant payload fields differ:
//   - AasDeleted:                         AAS identifies the removed shell (id-only
//     unless the source has a pre-image); the wire payload stays empty.
//   - every other type:                   AAS carries the full current shell
//     (after the change). A source that cannot read the shell back may fall
//     back to an id-only one.
//   - SmRefAdded, SmRefDeleted:           additionally SubmodelRef, the
//     affected Submodel reference.
//   - AssetInformationSet:                additionally AssetInformation, the
//     new value.
type AasEvent struct {
	Type             AasEventType
	AAS              aastypes.IAssetAdministrationShell
	SubmodelRef      aastypes.IReference
	AssetInformation aastypes.IAssetInformation
	Timestamp        time.Time

	// SourceReference, when set, is emitted as the payload's `source` — a
	// typed Reference to the BasicEventElement whose registration matched
	// this event. Mirrors SubmodelEvent.SourceReference.
	SourceReference map[string]any

	// SourceSemanticID, when set, is emitted as the payload's
	// `sourceSemanticId` (the matched BasicEventElement's own semanticId).
	SourceSemanticID map[string]any
}

// ChangeType implements Event.
func (e *AasEvent) ChangeType() string { return e.Type.String() }

// OccurredAt implements Event.
func (e *AasEvent) OccurredAt() time.Time { return e.Timestamp }
