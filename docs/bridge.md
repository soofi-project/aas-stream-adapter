# Bridge (BasicEventElement-driven routing)

`cmd/bridge` publishes only the changes that a `BasicEventElement` in the AAS
model subscribes to, addressed at the `messageTopic` the element declares. It
runs on MongoDB and PostgreSQL.

The bridge watches submodels (`SOURCE_ENTITY=submodel`) and, in the same
process, shells and concept descriptions, so BasicEventElements can observe
any of them. It maintains a live index of BasicEventElement registrations: an initial scan plus
the change stream. The index maintainer persists its stream position to
`INDEX_CHECKPOINT_PATH`. On a restart the index is rebuilt from a fresh scan,
and replayed changes that the scan already holds are not applied again.

All settings are in [configuration.md](configuration.md); this page explains
the bridge-specific behaviour.

## Sink map

`SINKS_FILE` names a YAML file that maps `messageBroker` references to named
sinks:

- A BasicEventElement whose `messageBroker` equals a listed reference is
  published on that sink.
- One without `messageBroker`, or with one no sink lists, goes to the default
  sink, which also holds the checkpoints.

References are matched by value (reference type, then every key's type and
value in order), so a reference copied from the model matches. Sink types are
`nats`, `mqtt` and `kafka`. See
[`deploy/compose/sinks.example.yaml`](../deploy/compose/sinks.example.yaml); a
test loads that file, so it stays valid.

Without `SINKS_FILE`, the bridge publishes on the one sink given by `SINK_TYPE`,
`SINK_URL` and `SINK_TOPIC`.

## Event perspectives

`EVENT_PERSPECTIVE` selects what the bridge delivers when a database change
matches a BasicEventElement registration.

### `change` (default)

The observed change is delivered at its native granularity, as the IDTA
Discussion Paper "Understanding AAS Events" describes it:
`observableReference` points at the element that changed, and `source` at the
registered BasicEventElement. Changes inside a submodel are reported at the
element that changed (see [events.md](events.md#granularity)), so a change of
a nested property arrives as an update of that property. It reaches the
BasicEventElements that observe the property or any element around it. A
BasicEventElement that observes an element *inside* the changed one is
reached only when that element was created or deleted as a whole, or is
atomic, such as a `SubmodelElementList`: an update of a collection changed
only the collection's own attributes, not what it contains.

Events are deduplicated per (BasicEventElement, destination): two distinct
BasicEventElements sharing a `messageTopic` each emit their own event with their
own `source`.

### `observable` (opt-in)

Each change is translated into the lifecycle of the **registered observable**:

- `observableReference` always points at the element the BasicEventElement
  observes;
- the change type reflects what happened *to the observable*: a change below it
  becomes an update of it, the deletion of its parent becomes its deletion;
- as in the `change` perspective, every BasicEventElement gets its own event per
  destination, with itself as `source`.

This perspective deviates from the Discussion Paper, with two consequences that
consumers must accept:

- **Spurious deletes.** When the update of an atomic parent, such as a
  `SubmodelElementList`, no longer contains the observed element, the bridge
  cannot tell "just deleted" from "never existed" and emits a delete, so that a
  real deletion is never lost. Consumers must treat deletes idempotently.
  Collections and entities do not produce them: their children are reported
  one by one.
- **Submodels only.** A BasicEventElement observing an AAS or a
  ConceptDescription gets no events in this perspective, because there is no
  lifecycle translation for them. The bridge drops those events with a debug
  log.

How a change maps onto the observable's lifecycle, with the changed path
relative to the observed path:

| Changed path | Change | Observable in the post-image | Delivered |
|---|---|---|---|
| the observable itself | created / updated / deleted | — | the same |
| below the observable (a container) | created / updated / deleted | — | updated |
| above (a parent) | created | present / absent | created / no event |
| above, an atomic parent such as a list | updated | present / absent | updated / deleted (spurious delete) |
| above | deleted | — | deleted |
| in another branch | any | — | no event |

A submodel-level change counts as a change above every observable in the
submodel. A submodel update whose element changes the bridge could break down
reaches only the BasicEventElements that observe the whole submodel: it
changed only the submodel's own attributes. A BasicEventElement that observes the whole submodel sees element
changes as changes below it, and submodel changes as changes to itself.

**Payload.** The observable as the event's commit left it, never read back from
the database:

- on an exact match it is the event's own post-image;
- for a change below the observable it is extracted from the submodel
  post-image the source attaches to every element event in this perspective
  (the whole submodel for a BasicEventElement that observes a submodel, which
  may be a different submodel than its own);
- for a change above it, it is extracted from the changed parent's post-image;
- deletes carry no payload.

Because the state never comes from a later read of the database, a lagging
bridge still publishes each commit's own state. The cost is event size, in this
mode only: on PostgreSQL the outbox rows of element events carry the whole
submodel. In the `change` perspective the sources do not attach the post-image.

### `source` field

In both perspectives the payload's `source` field is a typed IDTA `Reference` to
the registered BasicEventElement. It is omitted only when a backend can
reconstruct neither the BasicEventElement's key chain nor its idShort path.

## Emission order

When one database change fans out into several delivered events (several
registrations, or a full-submodel update expanded into per-element events), the
bridge emits them in hierarchical lifecycle order, so a consumer never sees a
child event for a container it does not know yet:

- across change types: deleted, then created, then updated;
- created and updated: parent before child (path depth ascending);
- deleted: child before parent (path depth descending);
- at equal depth: lexicographic by path.

This order reaches consumers only **per topic** and, on Kafka, per partition.
If parent and child BasicEventElements declare different `messageTopic`s, no
broker preserves the order across topics. On Kafka the bridge creates routed
topics with the broker's `num.partitions`; with more than one partition, parent
and child events can land on different partitions (see
[events.md](events.md#delivery-guarantees)).

## Commit barrier

A commit can change the registrations themselves, for example by adding a
BasicEventElement. Its events must be routed against the index as that commit
left it, so they wait at a commit barrier until the index maintainer has applied
the commit.

- In the `change` perspective only the element events of a commit that adds,
  removes or changes a BasicEventElement wait (the source marks such a commit).
  Ordinary element writes never wait.
- In the `observable` perspective every element event waits, because a
  BasicEventElement can be added by an element write.

`ROUTE_INDEX_BARRIER_TIMEOUT` (default 5 s) bounds the wait. After it:

- an event of a commit that may change registrations (the source marked it, or
  it creates or replaces a submodel whose document declares an active
  BasicEventElement) stops the bridge with an error, so that the restart routes
  it against a fresh scan. Raise the value if that repeats;
- any other held event is routed against the index as it is, and a warning is
  logged.

`ROUTE_INDEX_DELETE_BARRIER_TIMEOUT` (default 5 s) is how long the index keeps a
deleted submodel's registrations until the pipeline has routed that commit;
then they are removed anyway. A delete that carries the deleted submodel
(MongoDB pre-image, PostgreSQL replica unless `SOURCE_CONTENT_READ=live`) is
routed from the BasicEventElements it
declared, so it does not depend on this wait.

An invalid value of either setting is warned about and the default is used.
