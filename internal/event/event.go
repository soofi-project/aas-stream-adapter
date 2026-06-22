// Package event defines the core event model used by all source adapters
// (MongoDB, CouchDB, PostgreSQL) and the internal representation from which
// the IDTA wire-format payload is derived.
//
// The types in this package are adapter-internal. Publishing to a message
// broker happens through the IDTAEventPayload (see idta_payload.go), which
// is produced from these events by the EventPayload mapper (story #40).
package event

import (
	"context"
	"time"
)

// Event is the common interface implemented by every change observed by a
// source adapter. Concrete implementations are AasEvent, SubmodelEvent and
// ConceptDescriptionEvent.
type Event interface {
	// ChangeType returns the stable wire-name of the event (e.g. "AAS_CREATED").
	// This is the internal enum value; mapping to IDTA semantic IDs happens
	// in the EventPayload mapper (#40) using the IRI constants in semantic_ids.go.
	ChangeType() string

	// OccurredAt returns the time the change was observed. For database
	// sources this is typically the change-stream timestamp.
	OccurredAt() time.Time
}

// Compile-time assertions that the concrete event types satisfy Event.
var (
	_ Event = (*AasEvent)(nil)
	_ Event = (*SubmodelEvent)(nil)
	_ Event = (*ConceptDescriptionEvent)(nil)
)

// SourceAdapter watches an AAS backend database for changes and emits Events.
//
// Implementations must honor ctx: when ctx is cancelled they must stop
// emitting, drain and close the returned channel, and release all underlying
// resources (cursors, connections). Once the channel is closed, the consumer
// knows the adapter has fully shut down.
type SourceAdapter interface {
	// Name returns a human-readable identifier for this source, e.g.
	// "mongodb-aas-repo" or "couchdb-submodel-repo". The value is used for
	// logging and metrics only.
	Name() string

	// Start begins emitting Events on the returned channel.
	//
	// A non-nil error means the source could not be initialised at all; in
	// that case no channel is returned. After a successful Start the adapter
	// owns the channel: it emits zero or more Events, then closes the channel
	// exactly once when ctx is cancelled or when the underlying change stream
	// terminates irrecoverably.
	Start(ctx context.Context) (<-chan Event, error)
}
