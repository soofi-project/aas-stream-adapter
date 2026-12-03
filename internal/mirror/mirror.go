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
	"errors"
	"fmt"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// ErrSourceTerminated is returned by Run when the source channel closed
// unexpectedly (without ctx being cancelled), indicating the backend change
// stream dropped. The caller should exit non-zero so the orchestrator
// restarts the process from the last stored checkpoint.
var ErrSourceTerminated = errors.New("source stream terminated unexpectedly")

// ErrTopicRejected is the sentinel a sink wraps when its broker refuses a
// routed topic that ValidateTopic accepted. Such a refusal depends on broker
// state, so no check of the name alone can foresee it: Kafka, for one, treats
// '.' and '_' as the same character in topic names and refuses a topic that
// collides with an existing one. cmd/bridge skips that destination, as it skips
// a topic ValidateTopic rejects, rather than stopping every pipeline.
var ErrTopicRejected = errors.New("topic rejected by the broker")

// ErrEventTooLarge is the sentinel a sink wraps (via *EventTooLargeError) when
// the broker or the client library refuses a message for its size. A change
// event carries the whole entity, so a large submodel can exceed a broker's
// message limit. The pipeline deliberately halts on it instead of skipping the
// change: dropping a Created/Updated would leave every later element event or
// delete for that entity applied to a mirror that never saw its base state.
var ErrEventTooLarge = errors.New("event larger than the message size limit")

// EventTooLargeError describes one refused message. Size and Limit are in
// bytes and 0 when the sink could not learn them (a broker-side rejection
// reports no numbers). Hint names the setting that raises the limit.
type EventTooLargeError struct {
	Sink  string
	Size  int
	Limit int
	Hint  string
}

func (e *EventTooLargeError) Error() string {
	msg := e.Sink + ": event larger than the message size limit"
	if e.Size > 0 {
		msg += fmt.Sprintf(" (%d bytes", e.Size)
		if e.Limit > 0 {
			msg += fmt.Sprintf(", limit %d bytes", e.Limit)
		}
		msg += ")"
	} else if e.Limit > 0 {
		msg += fmt.Sprintf(" (limit %d bytes)", e.Limit)
	}
	return msg
}

// Is makes errors.Is(err, ErrEventTooLarge) match.
func (e *EventTooLargeError) Is(target error) bool { return target == ErrEventTooLarge }

// defaultPublishTimeout limits how long each Publish (and PublishTo) call
// is allowed to block before failing. If the broker does not acknowledge within
// this window the pipeline returns an error and restarts, preserving
// at-least-once delivery.
const defaultPublishTimeout = 30 * time.Second

// Checkpoint is an opaque, backend-specific position marker in a change stream
// (MongoDB resume token, PostgreSQL LSN). The Publisher and
// CheckpointStore treat it as an opaque blob and never interpret its contents.
type Checkpoint []byte

// StreamItem couples an observed event with a stream position to resume
// behind. For the last item of a change that position is immediately AFTER the
// change, so a successfully stored checkpoint never causes its own event to be
// replayed. When one change expands into several items (MongoDB), every item
// but the last carries the position BEFORE the change, so a restart in the
// middle of the expansion replays the whole change instead of losing its rest.
//
// When CheckpointOnly is true the item carries no Event — it exists solely to
// advance the durable checkpoint for a change that mapped to zero outgoing
// events (e.g. a no-op write or an unmapped operation). Run skips routing and
// publishing for such items and goes straight to Store.
type StreamItem struct {
	Event      event.Event
	Checkpoint Checkpoint

	// CheckpointOnly indicates this item exists only to persist the checkpoint;
	// Event is the zero value and must not be routed or published.
	CheckpointOnly bool

	// CommitID identifies the change's commit in the database log (MongoDB
	// oplog clusterTime, PostgreSQL commit LSN). It is unique per commit, not
	// per change: the changes of one MongoDB multi-document transaction share
	// it (see cdc.ChangeItems). It is carried for two purposes: so
	// the pipeline can attribute its publish and store spans to the same commit
	// the source's receive/reconstruct/handoff spans carry, and so the sinks
	// can stamp the wire payload's commitId correlation field. Empty only on
	// inbound paths (Kafka/NATS) where there is no database commit behind the
	// change.
	CommitID string

	// MoreInCommit is true on every item of a commit except its last: one
	// database commit can yield several items that share a CommitID (one per
	// entity or root element in PostgreSQL, a multi-event expansion in
	// MongoDB). Whoever signals "commit CommitID is done" to another stream
	// (RoutedConfirmer here, the route index Maintainer's Applied watermark)
	// does so only on the item where MoreInCommit is false; signalling on an
	// earlier item would release a waiter while the rest of the commit is
	// still in flight. The zero value means "the commit ends here", so a
	// source that does not track commit boundaries keeps one-item-per-commit
	// semantics and never stalls a waiter.
	MoreInCommit bool

	// ChangesRegistrations is true on every item of a commit that adds,
	// removes or changes a BasicEventElement, so the commit may change the
	// route index's registrations. The source sets it from the commit itself
	// (MongoDB: the BasicEventElements before and after the change differ;
	// PostgreSQL: the commit writes a BasicEventElement row). An EventBarrier
	// holds the element events of such a commit until the index has applied
	// it; Run processes items in order, so later commits then route against
	// the new registrations too. False for every other commit, whose events
	// are never held for it.
	ChangesRegistrations bool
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
	// from == nil starts where the source has no history to replay: the
	// current position for MongoDB, Kafka and NATS (live tail; no backfill of
	// pre-existing data), the first remaining outbox row for the PostgreSQL
	// replica, whose rows are undelivered by construction. from != nil
	// resumes the stream BEHIND this checkpoint, so the first item emitted is
	// the change that followed the checkpointed position.
	//
	// A non-nil error means the source could not be initialised at all; in
	// that case no channel is returned. After a successful Start the adapter
	// owns the channel: it emits zero or more StreamItems, then closes the
	// channel exactly once when ctx is cancelled or when the underlying change
	// stream terminates irrecoverably.
	Start(ctx context.Context, from Checkpoint) (<-chan StreamItem, error)
}

// CheckpointConfirmer is an optional extension of SourceAdapter for sources
// that must know when a checkpoint became durable — e.g. to advance state that
// must never run ahead of the resume point.
//
// Without it a source can only infer durability from the pipeline's strict
// sequencing: because the item channel is unbuffered, the acceptance of item
// n+1 proves item n was published and stored. That inference is one item late
// and, worse, never arrives at all on an idle stream, so state gated on it
// would sit permanently one transaction behind. ConfirmCheckpoint says the same
// thing explicitly and on time.
//
// It is called from Run's goroutine, immediately after the checkpoint was
// stored, and therefore concurrently with whatever goroutine feeds the item
// channel — implementations must be safe for that.
type CheckpointConfirmer interface {
	// ConfirmCheckpoint reports that cp has been durably stored. It is called
	// only after a successful Store, never after a failed one, so the source
	// may treat cp as the position a restart would resume behind.
	ConfirmCheckpoint(cp Checkpoint)
}

// ReadyNotifier is an optional extension of SourceAdapter for sources that can
// tell when changes are no longer missed: the PostgreSQL replication slot
// exists, or the MongoDB change stream is open. The slot retains the WAL from
// its creation, so it is ready even if its stream has not started yet.
// A change committed before that point can be missed. That happens to MongoDB
// on a first start; with a resume token, or with a slot that retains the WAL,
// the change is replayed instead. An orchestrator that starts the producer
// therefore waits for the signal. OnReady registers fn, which the source calls
// once, from any goroutine; if the source is already ready, fn runs
// immediately.
type ReadyNotifier interface {
	OnReady(fn func())
}

// Publisher serialises and publishes an Event to the broker, blocking until the
// broker acknowledges. Encoding (json/json+blob) is the Publisher's concern.
type Publisher interface {
	// Name returns a human-readable identifier for this sink. Logging/metrics only.
	Name() string

	// Publish serialises ev and publishes it, returning only after the broker
	// has acknowledged. A non-nil error means the event was not durably
	// accepted; the caller must not advance the checkpoint.
	//
	// env carries what the pipeline knows beyond the change itself: the
	// commit identifier (see StreamItem.CommitID), shared by every event of
	// one commit, and the matched BasicEventElement's source and observable
	// references (zero for the passthrough mirror). The sink maps ev and env
	// to the wire payload with event.ToIDTAPayload.
	Publish(ctx context.Context, ev event.Event, env event.Envelope) error

	// Close releases the publisher's broker resources.
	Close() error
}

// TopicPublisher is an optional extension of Publisher for sinks that can
// address a topic per message (Kafka topic, NATS subject, MQTT topic). The
// pipeline uses PublishTo when a RoutedEvent carries a topic override and the
// configured Publisher implements this interface; otherwise it falls back to
// Publish on the sink's configured default topic.
type TopicPublisher interface {
	Publisher

	// PublishTo behaves like Publish but publishes to topic instead of the
	// sink's configured default topic. See Publisher.Publish for env.
	PublishTo(ctx context.Context, topic string, ev event.Event, env event.Envelope) error
}

// TopicValidator is an optional extension of TopicPublisher for sinks whose
// broker accepts only some topic names. Part 1 allows any messageTopic of 1
// to 255 characters, but Kafka rejects '/' and NATS rejects whitespace, and
// MQTT drops wildcard topics while the client still reports success.
// ValidateTopic returns an error for a topic the sink's broker would not
// deliver to, so a router can skip that destination instead of handing the
// sink an event it cannot publish.
type TopicValidator interface {
	ValidateTopic(topic string) error
}

// SinkSelector is an optional extension of Publisher for a set of sinks
// (cmd/bridge with SINKS_FILE): Run asks it, per outgoing event, which sink
// takes the event, by the event's BrokerRef, and publishes on that sink. Run
// never calls the selector's own Publish or PublishTo.
//
// Select must be safe for concurrent use: cmd/bridge shares one selector
// between its pipelines.
type SinkSelector interface {
	Publisher

	// Select returns the sink for a messageBroker reference key: the sink
	// the key is mapped to, else (empty or unmapped key) the default sink.
	// name identifies the sink in spans and errors.
	Select(brokerRef string) (name string, pub Publisher)
}

// RoutedEvent is one outgoing event produced by a Router, together with its
// resolved destination.
type RoutedEvent struct {
	Event event.Event

	// Envelope holds the per-registration references the Router resolved
	// (source, sourceSemanticId, an observable override) and the commit
	// identifier, which the pipeline stamps from the source's StreamItem
	// after routing, so every event of one commit -- including events the
	// Router synthesized -- carries it on the wire. The Router leaves Event
	// itself as the source produced it (or as it synthesized it), so one
	// observed change is shared, unmodified, by all registrations it matches.
	Envelope event.Envelope

	// Topic overrides the sink's configured default topic; "" keeps the
	// default. Resolved from the subscribing BasicEventElement's messageTopic
	// by model-driven routers; always "" for the passthrough mirror.
	Topic string

	// BrokerRef is the canonical key (aasref.ReferenceKey) of the subscribing
	// BasicEventElement's messageBroker reference; "" means "the default
	// sink". It selects the sink when the Publisher is a SinkSelector: "" or
	// an unmapped key goes to the default sink (the router warns once per
	// unmapped key) rather than being dropped. A plain Publisher is the only
	// sink, and BrokerRef is not consulted.
	BrokerRef string
}

// Router is the routing-policy seam between the source and the publisher. For
// each observed event it returns the outgoing events to publish, in publish
// order: an empty slice drops the event, a single element passes it through,
// and multiple elements expand one observed change into several.
//
// The mirror (cmd/adapter) uses a PassthroughRouter that emits every event
// unchanged to the default destination; a BasicEventElement-driven router
// (cmd/bridge) filters events based on the AAS model and resolves each match's
// destination from the subscribing BasicEventElement. Both
// flavours share the identical source/publisher plumbing — only the Router
// policy differs (see the development notes "Architecture & Project Split").
type Router interface {
	// Route derives the outgoing events for ev. They are published in order
	// before the source checkpoint advances, so an expanded change keeps
	// at-least-once delivery of every element while still checkpointing once.
	Route(ctx context.Context, ev event.Event) ([]RoutedEvent, error)
}

// EventBarrier is an optional extension of Router for routers that must wait
// for an out-of-band condition before Route is safe to call — e.g. the
// BasicEventElement router waiting for the route index maintainer to have
// applied the same commit, closing the create/update direction of the
// Maintainer/Pipeline race. Run checks for it once per source, like
// CheckpointConfirmer, and calls Await immediately before Route for every
// non-CheckpointOnly item.
type EventBarrier interface {
	// Await blocks until it is safe to route it.Event, or ctx is cancelled.
	// The item carries the commit (CommitID) and whether the commit changes
	// registrations (ChangesRegistrations). A non-nil error aborts Run,
	// exactly like an error from Route; an implementation that only wants to
	// bound its own wait must swallow its own timeout internally and return
	// nil so the pipeline proceeds rather than stalling forever.
	Await(ctx context.Context, it StreamItem) error
}

// RoutedConfirmer is an optional extension of Router that is notified with
// the CommitID of every commit once the pipeline has processed all of its
// items — after Route/publish (if any) and after the checkpoint of the
// commit's last item (MoreInCommit false) was durably stored, including
// checkpoint-only items (a no-op CommitID is a no-op for the receiver). Run
// resolves this once per Router, like EventBarrier.
//
// This is the mirror image of EventBarrier: instead of the Pipeline waiting
// on the Maintainer, the route index Maintainer waits on this signal before
// removing a deleted submodel's registrations, so a delete's Route call can
// never race ahead of a still-in-flight Index cleanup for the same commit —
// closing the delete direction of the Maintainer/Pipeline race.
type RoutedConfirmer interface {
	// ConfirmRouted reports that every stream item of the commit with this
	// CommitID has been fully processed (routed, published, and its
	// checkpoint stored). Called from Run's goroutine, immediately after the
	// Store call for the commit's last item succeeds.
	ConfirmRouted(commitID string)
}

// CheckpointStore persists the last successfully published stream position.
// The pipelines keep it in the broker itself (Kafka compacted topic, NATS
// JetStream KV, MQTT retained message), so the adapter pod stays stateless
// across restarts. The bridge's route index Maintainer has no broker of its
// own and uses the file store (internal/checkpoint/file), which needs a volume
// that survives restarts.
type CheckpointStore interface {
	// Load returns the last stored checkpoint, or nil if none has been stored
	// yet (first start; see SourceAdapter.Start for where nil begins).
	Load(ctx context.Context) (Checkpoint, error)

	// Store durably persists cp as the new resume position. It must only be
	// called after the corresponding event has been successfully published.
	Store(ctx context.Context, cp Checkpoint) error

	// Close releases the store's broker resources.
	Close() error
}
