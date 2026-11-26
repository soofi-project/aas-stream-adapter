package event

import aastypes "github.com/FriedJannik/aas-go-sdk/types"

// Envelope is what the pipeline knows about one outgoing event beyond the
// change itself: the commit it belongs to and, for a BasicEventElement-driven
// router, the registration that matched it. A source never sets it. The
// router fills one per (registration, destination), the pipeline stamps
// CommitID, and the payload mapper reads it next to the Event, so the change
// a source observed stays unmodified across all registrations it matches.
//
// The zero value is the passthrough mirror's envelope: no BasicEventElement,
// so `source` and `sourceSemanticId` are omitted and observableReference is
// derived from the changed element.
type Envelope struct {
	// CommitID is the change's identifier in the database log (MongoDB
	// clusterTime, PostgreSQL commit LSN), shared by every event one commit
	// produced. Empty on paths without a commit (inbound mirror).
	CommitID string

	// Source is the Reference to the BasicEventElement whose registration
	// matched, emitted as the payload's `source`. Nil omits it (passthrough,
	// or a registration whose BasicEventElement path is unknown).
	Source aastypes.IReference

	// SourceSemanticID is the matched BasicEventElement's own semanticId,
	// emitted as `sourceSemanticId`. It describes the element Source names,
	// so it is only set together with Source.
	SourceSemanticID aastypes.IReference

	// Observable, when set, replaces the derived observableReference: the
	// observable-perspective translation points it at the registered
	// observable instead of the element that actually changed.
	Observable aastypes.IReference

	// ObservableSemanticID is emitted as `observableSemanticId` when
	// Observable is set, as is (nil omits it). Without Observable the mapper
	// derives it from the changed element and ignores this field.
	ObservableSemanticID aastypes.IReference
}
