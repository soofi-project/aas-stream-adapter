package event

// IRI constants for change-type semantic IDs. The IDTA EventPayload mapper
// (#40) uses these to populate SourceSemanticID/ObservableSemanticID on the
// wire-format payload instead of the internal enum string values (e.g.
// "AAS_CREATED").
//
// The values follow the AAS V3 IRI pattern (https://admin-shell.io/aas/3/0/).
// They must be validated against the published IDTA whitepaper "Events on the
// Asset Administration Shell" (May 2025) when implementing #40 — treat them
// as DRAFT until confirmed.
const (
	// IRIChangeTypeCreated denotes the semantic ID for element creation.
	IRIChangeTypeCreated = "https://admin-shell.io/aas/3/0/ChangeType/Created"

	// IRIChangeTypeUpdated denotes the semantic ID for element modification.
	IRIChangeTypeUpdated = "https://admin-shell.io/aas/3/0/ChangeType/Updated"

	// IRIChangeTypeDeleted denotes the semantic ID for element deletion.
	IRIChangeTypeDeleted = "https://admin-shell.io/aas/3/0/ChangeType/Deleted"
)
