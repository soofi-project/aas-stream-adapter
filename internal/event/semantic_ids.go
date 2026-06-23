package event

import "os"

const (
	// IRIChangeTypeCreated is the semantic ID for element creation.
	IRIChangeTypeCreated = "https://fai2.cos.dfki.de/aas/ChangeType/Created"

	// IRIChangeTypeUpdated is the semantic ID for element modification.
	IRIChangeTypeUpdated = "https://fai2.cos.dfki.de/aas/ChangeType/Updated"

	// IRIChangeTypeDeleted is the semantic ID for element deletion.
	IRIChangeTypeDeleted = "https://fai2.cos.dfki.de/aas/ChangeType/Deleted"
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
