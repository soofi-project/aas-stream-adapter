// Package mirror defines the core contracts of the database-to-broker
// mirroring path: the resumable SourceAdapter, the Publisher and the
// CheckpointStore, plus the transport types (Checkpoint, StreamItem) that
// carry stream position alongside the domain events from package event.
//
// Stream position is deliberately a transport concern: it travels in
// StreamItem, never inside event.Event. The CheckpointStore is a separate
// seam from the Publisher (both talk to the same broker, but stay
// independently testable) so the "at most one replay" guarantee can be
// verified with in-memory doubles, without a real broker.
//
// The sequential pipeline that drives these contracts lives in pipeline.go.
package mirror

import (
	"context"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// Checkpoint is an opaque, backend-specific position marker in a change stream
// (MongoDB resume token, PostgreSQL LSN). The Publisher and
// CheckpointStore treat it as an opaque blob and never interpret its contents.
type Checkpoint []byte

// StreamItem couples an observed event with the stream position immediately
// AFTER it. Because the checkpoint marks the position after the event and a
// source resumes BEHIND a checkpoint, a successfully stored checkpoint never
// causes its own event to be replayed.
type StreamItem struct {
	Event      event.Event
	Checkpoint Checkpoint
}

// SourceAdapter watches an AAS backend database for changes and emits
// StreamItems, supporting resume after a restart or crash.
//
// Implementations must honor ctx: when ctx is cancelled they must stop
// emitting, drain and close the returned channel, and release all underlying
// resources (cursors, connections). Once the channel is closed, the consumer
// knows the adapter has fully shut down.
type SourceAdapter interface {
	// Name returns a human-readable identifier for this source, e.g.
	// "mongodb-aas-repo". Used for logging and metrics only.
	Name() string

	// Start begins emitting StreamItems on the returned channel.
	//
	// from == nil starts at the current position (live tail; no backfill of
	// pre-existing data). from != nil resumes the stream BEHIND this
	// checkpoint, so the first item emitted is the change that followed the
	// checkpointed position.
	//
	// A non-nil error means the source could not be initialised at all; in
	// that case no channel is returned. After a successful Start the adapter
	// owns the channel: it emits zero or more StreamItems, then closes the
	// channel exactly once when ctx is cancelled or when the underlying change
	// stream terminates irrecoverably.
	Start(ctx context.Context, from Checkpoint) (<-chan StreamItem, error)
}

// Publisher serialises and publishes an Event to the broker, blocking until the
// broker acknowledges. Encoding (json/json+blob) is the Publisher's concern.
type Publisher interface {
	// Name returns a human-readable identifier for this sink. Logging/metrics only.
	Name() string

	// Publish serialises ev and publishes it, returning only after the broker
	// has acknowledged. A non-nil error means the event was not durably
	// accepted; the caller must not advance the checkpoint.
	Publish(ctx context.Context, ev event.Event) error

	// Close releases the publisher's broker resources.
	Close() error
}

// Router is the routing-policy seam between the source and the publisher. For
// each observed event it returns the outgoing events to publish, in publish
// order: an empty slice drops the event, a single element passes it through,
// and multiple elements expand one observed change into several.
//
// The mirror (cmd/adapter) uses a PassthroughRouter that emits every event
// unchanged; a BasicEventElement-driven router (cmd/bridge) filters and/or
// expands events based on the AAS model (#98, #100). Both flavours share the
// identical source/publisher plumbing — only the Router policy differs (see
// the development notes "Architecture & Project Split").
type Router interface {
	// Route derives the outgoing events for ev. They are published in order
	// before the source checkpoint advances, so an expanded change keeps
	// at-least-once delivery of every element while still checkpointing once.
	Route(ctx context.Context, ev event.Event) ([]event.Event, error)
}

// CheckpointStore persists the last successfully published stream position, in
// the broker itself (Kafka compacted topic, NATS JetStream KV, MQTT retained
// message), so the adapter pod stays stateless across restarts.
type CheckpointStore interface {
	// Load returns the last stored checkpoint, or nil if none has been stored
	// yet (first start ⇒ live tail).
	Load(ctx context.Context) (Checkpoint, error)

	// Store durably persists cp as the new resume position. It must only be
	// called after the corresponding event has been successfully published.
	Store(ctx context.Context, cp Checkpoint) error

	// Close releases the store's broker resources.
	Close() error
}
