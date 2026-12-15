package event

import "os"

// The default change-type IRIs are the ones the IDTA Discussion Paper
// "Understanding AAS Events" uses for the kinds of change.
const (
	// IRIChangeTypeCreated is the semantic ID for element creation.
	IRIChangeTypeCreated = "https://www.AAS.io/Event/create"

	// IRIChangeTypeUpdated is the semantic ID for element modification.
	IRIChangeTypeUpdated = "https://www.AAS.io/Event/update"

	// IRIChangeTypeDeleted is the semantic ID for element deletion.
	IRIChangeTypeDeleted = "https://www.AAS.io/Event/delete"
)

// ChangeTypeSemantics holds the change-type IRIs used to populate
// SourceSemanticID on the wire-format payload.
type ChangeTypeSemantics struct {
	Created string
	Updated string
	Deleted string
}

// LoadChangeTypeSemantics returns the change-type IRIs, defaulting to the
// IRIChangeType* constants. Each is optionally overridden by:
//
//	AAS_EVENT_SEMID_CREATED
//	AAS_EVENT_SEMID_UPDATED
//	AAS_EVENT_SEMID_DELETED
func LoadChangeTypeSemantics() ChangeTypeSemantics {
	s := ChangeTypeSemantics{
		Created: IRIChangeTypeCreated,
		Updated: IRIChangeTypeUpdated,
		Deleted: IRIChangeTypeDeleted,
	}
	if v := os.Getenv("AAS_EVENT_SEMID_CREATED"); v != "" {
		s.Created = v
	}
	if v := os.Getenv("AAS_EVENT_SEMID_UPDATED"); v != "" {
		s.Updated = v
	}
	if v := os.Getenv("AAS_EVENT_SEMID_DELETED"); v != "" {
		s.Deleted = v
	}
	return s
}
