# AAS Stream Adapter

A lightweight event bridge that taps into database change streams of Asset Administration Shell (AAS) backends and forwards them to message brokers.

## Overview

AAS reference implementations (e.g. BaSyx) persist their data in document or relational databases. When AAS elements are created, updated, or deleted, the underlying database records the change — but application-level events can lose ordering guarantees under concurrent writes or horizontal scaling.

`aas-stream-adapter` solves this by attaching directly to the database change stream (MongoDB Change Streams, PostgreSQL WAL). Changes are captured in database-guaranteed order and published to a configurable message broker.

```
MongoDB        ─┐
                ├─→  aas-stream-adapter  ─→  NATS / MQTT / Kafka
PostgreSQL     ┘
```

This enables downstream consumers — such as a Neo4j graph mirror — to maintain a consistent, correctly-ordered view of the AAS model, which an AI agent can then query via Cypher without the multi-hop overhead of the AAS REST API.

The module ships **three binaries** that share the same plumbing and differ
only in routing policy and direction:

- **`cmd/adapter`** — passthrough mirror (OUT): every observed change is
  published.
- **`cmd/bridge`** — BasicEventElement-driven (OUT): only changes that a
  `BasicEventElement` in the AAS model subscribes to are published, addressed
  at the `messageTopic` the element declares. It watches the submodel
  collection (`SOURCE_ENTITY=submodel`), maintains a live index of
  BasicEventElement registrations (initial scan + change stream), and persists
  the index maintainer's stream position to `INDEX_CHECKPOINT_PATH`
  (default `data/route-index-checkpoint`). On a restart the index is rebuilt
  from a fresh scan, and replayed changes the scan already holds are not
  applied again. Runs on MongoDB and PostgreSQL.
- **`cmd/importer`** — passthrough IN-mirror: consumes the change events an
  OUT adapter published to the broker and applies them to a **target** BaSyx
  AAS environment via its REST API, with idempotent apply (safe under
  at-least-once replay) and echo-loop suppression for the dual-adapter case.
  The consumer offset is checkpointed in the source broker, so the pod stays
  stateless. See [Importer Configuration](#importer-configuration).

All are built from the same Dockerfile; select with the `BINARY` build arg
(`adapter`, default, `bridge`, or `importer`).

## Supported Sources

| Source     | Mechanism                  | AAS Backend         |
|------------|----------------------------|---------------------|
| MongoDB    | Change Streams (oplog)     | BaSyx Java/Go       |
| PostgreSQL | Logical replication (WAL)  | BaSyx Go services   |

BaSyx .NET ([eclipse-basyx/basyx-dotnet](https://github.com/eclipse-basyx/basyx-dotnet)) is intentionally not supported: it only implements AAS API v1 (one major version behind the v3 stack used everywhere else in this project) and ships no MongoDB-backed persistence, so there is no change stream for an adapter to listen to. BaSyx Python is also not supported: its server exposes only AAS and Submodel repositories (no ConceptDescription repository) and serves from a LocalFileBackend rather than a CouchDB backing store, so there is no populated `_changes` feed for an adapter to observe.

### Supported BaSyx Go versions

The PostgreSQL source reads event content (submodels, elements, shells)
through BaSyx Go's own read path, embedded from exactly one release
(`third_party/basyx-go-components`, its `VERSION` names the tag and any
patches). An adapter build therefore supports exactly one BaSyx Go version.
At startup it refuses every other schema (`cdc.SupportedSchemaVersions`).

| BaSyx Go | Schema   | Notes |
|----------|----------|-------|
| 1.1.6    | `v1.2.4` | Embedded and pinned (`BASYX_GO_VERSION`). Temporal values (`xs:date`, `xs:time`, `xs:dateTime`) are stored verbatim as text and arrive in events unchanged. One local patch: BaSyx Go 1.1.6 drops a BasicEventElement's `messageBroker` on read, in its REST API too; the embedded copy keeps it (`scripts/vendor-basyx/patches/`). |

To upgrade BaSyx Go:

1. Build the adapter for the new release: `scripts/vendor-basyx.sh <tag>`,
   `go mod tidy`, then move `cdc.SupportedSchemaVersions` and re-run the
   REST parity tests.
2. Stop the old adapter **before** BaSyx Go's configuration service migrates
   the primary. A schema migration is DDL and does not reach the replica
   through the log, while the rows a patch rewrites do. An adapter running
   across the upgrade would replay those rows into a replica of the old
   schema.
3. Upgrade BaSyx Go, then migrate the replica with the new version's
   configuration service.
4. Start the new adapter once with `SOURCE_REPLICA_RESEED=1` to re-seed the
   replica.

## Supported Sinks

| Sink  | Notes                        |
|-------|------------------------------|
| NATS  | Recommended (JetStream)      |
| MQTT  | Lightweight pub/sub          |
| Kafka | For existing Kafka deployments |
| HTTP  | IDTA REST push, `cmd/adapter` only: POSTs every event to one fixed endpoint, fire-and-forget (no checkpoint, no delivery guarantee) |

`cmd/adapter` connects one source to one sink. `cmd/bridge` publishes on one
default sink, or on several selected by a BasicEventElement's `messageBroker`
(see [Sink map](#sink-map-cmdbridge)).

## Configuration

The adapter is configured through environment variables (12-factor style). The
one file is the bridge's optional [sink map](#sink-map-cmdbridge). All settings
are read once at startup, validated, and the process refuses to start on an
invalid configuration. Some settings that do not apply are reported with a
warning: a source setting the configured source ignores (a PostgreSQL setting on
a MongoDB source, and the reverse), a bridge setting on `cmd/adapter`,
`READY_FILE` on `cmd/bridge`, and `AAS_REPO_URL`/`SM_REPO_URL`, which no binary
reads.

| Variable            | Required | Default       | Description                                                                 |
|---------------------|----------|---------------|-----------------------------------------------------------------------------|
| `SOURCE_TYPE`       | yes      | —             | Backend database: `mongodb` or `postgresql`.                               |
| `SOURCE_ENTITY`     | yes      | —             | AAS entity to watch: `aas`, `submodel` or `conceptdescription`.             |
| `SOURCE_URI`        | yes      | —             | Backend connection string (e.g. `mongodb://user:pass@host:27017/db`).       |
| `SOURCE_DATABASE`   | no       | derived       | Database name. Empty: derived from the URI / source default.                |
| `SOURCE_AAS_COLLECTION`, `SOURCE_SM_COLLECTION`, `SOURCE_CD_COLLECTION` | no | source default | MongoDB collection of the AAS, submodel and concept-description source (defaults `aas-repo`, `submodel-repo`, `cd-repo`). The bridge runs all three sources in one process, so each has its own setting. Ignored with PostgreSQL (fixed tables). |
| `SOURCE_COLLECTION` | no       | source default| Alias for the setting of the entity named by `SOURCE_ENTITY` (for the bridge: the submodel collection). Never applies to the other entities. If both are set to different values, the process refuses to start (MongoDB only). |
| `SOURCE_REPLICA_URI` | PostgreSQL | —            | DSN of the replica database the PostgreSQL source applies every commit to and reads event content from. Each adapter or bridge process needs a database of its own, never the primary's (the seed empties it); a process holds its replica exclusively (a session-level advisory lock, so connect directly or through a session-mode pooler, not a transaction-mode one) and a second one is refused at the start, `SOURCE_REPLICA_RESEED` included. If the hold is lost, the process stops. It must be migrated by BaSyx' configuration service at the primary's version; its role needs ownership of the replica's tables and `GRANT SET ON PARAMETER session_replication_role` (PostgreSQL 15+). Ignored with MongoDB. |
| `SOURCE_REPLICA_RESEED` | no    | unset         | PostgreSQL only: `1` permits re-seeding a replica that cannot resume from its slot (slot dropped or invalidated, replica lost, restored from an older copy or seeded from another cluster). Changes committed between the replica's last position and the new seed produce no events, so the adapter never re-seeds on its own. |
| `SOURCE_CONTENT_READ` | no      | `replica`     | PostgreSQL only: `replica` reads event content from the replica as the commit left it. `live` reads the primary at processing time and publishes the state of now; it exists for measurements and must not be used in a deployment. |
| `SINK_TYPE`         | yes, unless `SINKS_FILE` | —             | Sink: `nats`, `mqtt`, `kafka`, or `http` (`cmd/adapter` only; the bridge rejects it). Must stay unset with `SINKS_FILE`. |
| `SINK_URL`          | yes, unless `SINKS_FILE` | —             | Broker connection URL (e.g. `nats://host:4222`), or for `http` the endpoint every event is POSTed to. Credentials in the URL are redacted in logs. |
| `SINK_TOPIC`        | no       | sink default  | Subject/topic/stream to publish to. Empty: the sink's default. Ignored by `http`. |
| `SINKS_FILE`        | no       | unset         | `cmd/bridge` only: path of the [sink map](#sink-map-cmdbridge). Replaces `SINK_TYPE`, `SINK_URL` and `SINK_TOPIC`. |
| `SINK_MQTT_QOS`     | no       | `1`           | MQTT sink only: QoS `0`, `1` or `2`. `0` is at-most-once. |
| `SINK_HTTP_TIMEOUT` | no       | `10s`         | HTTP sink only: timeout of one POST, a Go duration. |
| `SINK_HTTP_MAX_ATTEMPTS` | no  | `4`           | HTTP sink only: POST attempts per event, retries included. A network error, 429 or 5xx is retried with backoff; `Retry-After` is honoured up to 5 s. |
| `CHECKPOINT_TYPE`   | no       | = `SINK_TYPE` | Checkpoint store backend (`nats`/`mqtt`/`kafka`). The store lives in the broker, so it defaults to the sink's broker. Must stay unset for `http`, which keeps no checkpoint. |
| `CHECKPOINT_TOPIC`  | no       | store default | Subject/topic/stream checkpoints are stored in. Empty: the checkpoint store's default. The checkpoint key is the source kind only (e.g. `mongodb-submodel-repo`), so two deployments that share a broker must each set their own `CHECKPOINT_TOPIC`, or one resumes from the other's position. |
| `PAYLOAD_ENCODING`  | no       | `json`        | Wire encoding of the event payload: `json` or `json+blob`.                  |
| `EVENT_PERSPECTIVE` | no       | `change`      | `cmd/bridge` only: what is delivered per matched BasicEventElement — `change` or `observable`. See [Event Perspectives](#event-perspectives-cmdbridge). |
| `EVENT_METRICS`     | no       | `off`         | Per-event timing spans: `off` or `log`. `log` emits one structured line per pipeline phase at level `info`; `off` costs nothing on the hot path. |
| `LOG_LEVEL`         | no       | `info`        | Log verbosity: `debug`, `info`, `warn` or `error`. `EVENT_METRICS=log` needs this at `info` or lower, or the spans are recorded and then dropped by the handler. |
| `READY_FILE`        | no       | unset         | `cmd/adapter` only: path of a marker file the adapter writes once its source is observing changes (PostgreSQL: the replica is resumed or seeded and its replication slot exists; MongoDB: change stream open) and removes at start and shutdown. Unset disables it. `adapter healthcheck` exits 0 while the file exists, for a container health check defined by the consumer. The marker means changes are no longer missed: PostgreSQL retains the WAL from slot creation, MongoDB opens the stream at "now" on a first start. A producer that writes before that point may not be observed, because there is no initial snapshot. On a read-only root filesystem point it at a tmpfs or volume. |
| `ROUTE_INDEX_BARRIER_TIMEOUT` | no | `5` | `cmd/bridge` only: whole seconds an event held at the commit barrier (see [Event Perspectives](#event-perspectives-cmdbridge)) waits for the registration index. Then an event of a commit that may change registrations (the source marked it, or it creates or replaces a submodel whose document declares an active BasicEventElement) stops the bridge with an error, so the restart routes it against a fresh scan. Raise the value if that repeats. Any other held event is routed against the index as it is, and a warning is logged. An invalid value is warned about and the default used. |
| `ROUTE_INDEX_DELETE_BARRIER_TIMEOUT` | no | `5` | `cmd/bridge` only: whole seconds the index keeps a deleted submodel's registrations until the pipeline has routed that commit; then they are removed anyway. A delete that carries the deleted submodel (MongoDB pre-image, PostgreSQL replica unless `SOURCE_CONTENT_READ=live`) is routed from the BasicEventElements it declared, so it does not depend on this wait. An invalid value is warned about and the default used. |
| `SINK_KAFKA_MAX_MESSAGE_BYTES` | no | `10485760` | Kafka sink only: largest message the producer sends, in bytes. Must not exceed the broker's `message.max.bytes`. See [Message size](#message-size). |

Enum values (`*_TYPE`, `SOURCE_ENTITY`, `PAYLOAD_ENCODING`, `EVENT_PERSPECTIVE`,
`EVENT_METRICS`, `LOG_LEVEL`) are matched
case-insensitively, and surrounding whitespace is trimmed from every value.

Example:

```sh
export SOURCE_TYPE=mongodb
export SOURCE_ENTITY=aas
export SOURCE_URI="mongodb://localhost:27017/aas"
export SINK_TYPE=nats
export SINK_URL="nats://localhost:4222"
```

### Sink map (cmd/bridge)

`SINKS_FILE` names a YAML file that maps `messageBroker` references to named
sinks. A BasicEventElement whose `messageBroker` equals a listed reference is
published on that sink. One without `messageBroker`, or with one no sink lists,
goes to the default sink, which also holds the checkpoints. References are
matched by value (reference type, then every key's type and value in order), so
a reference copied from the model matches. Sink types are `nats`, `mqtt` and
`kafka`. See [`deploy/compose/sinks.example.yaml`](deploy/compose/sinks.example.yaml);
a test loads that file, so it stays valid.

### Event Perspectives (cmd/bridge)

`EVENT_PERSPECTIVE` selects what the bridge delivers when a database change
matches a `BasicEventElement` registration (design:
`SPEC-observable-perspective-eventing.md`):

- **`change` (default, Discussion-Paper-conform):** the observed change is
  delivered at its native granularity — `observableReference` points at the
  actually changed element and `source` at the registered BasicEventElement.
  Events are deduplicated per (BasicEventElement, destination): two distinct
  BEEs sharing a `messageTopic` each emit their own event with their own
  `source`.
- **`observable` (opt-in):** each change is translated into the **registered
  observable's** lifecycle — `observableReference` always points at the element
  the BEE observes, the event type reflects what happened *to the observable*
  (a change below it becomes an update of it; the parent's deletion becomes its
  deletion), and, as in the change perspective, every BEE gets its own event
  per destination, with itself as `source`. This
  perspective is a documented deviation from the Discussion Paper with two
  consequences consumers must accept:
  - **Spurious deletes:** when a parent update no longer contains the observed
    element, the bridge cannot distinguish "just deleted" from "never existed"
    (no pre-image) and emits a delete so a real deletion is never lost. Deletes
    must be treated idempotently.
  - **Submodels only:** a BEE observing an AAS or a ConceptDescription gets no
    events in this perspective (there is no lifecycle translation for them);
    the bridge drops those events with a debug log only.

  **Payload:** the observable as the event's commit left it, never read back
  from the database. On an exact match it is the event's own post-image. For a
  change below the observable it is extracted from the submodel post-image the
  source attaches to every element event in this perspective (the whole
  submodel for a submodel-level BEE). For a change above it, it is extracted
  from the changed parent's post-image. Deletes carry no payload.

In both perspectives the payload's `source` field is a typed IDTA `Reference`
to the registered BasicEventElement. It is omitted only when a backend can
reconstruct neither the BEE's key chain nor its idShort path.

**Emission ordering (both perspectives):** when one database change fans out
into multiple delivered events (several registrations, or a full-submodel
update expanded into per-element events), the bridge emits them in
hierarchical lifecycle order, so a consumer never sees a child event for a
container it does not know yet:

- across change types: deleted → created → updated
- created/updated: parent before child (path depth ascending)
- deleted: child before parent (path depth descending)
- tie-break at equal depth: lexicographic by path

This guarantee only carries through to consumers **per topic** (and per
partition/broker): if parent and child BasicEventElements declare different
`messageTopic`s, no broker preserves ordering across topic boundaries — a
documented limit, not a bug.

**Payload below the observable (observable perspective only):** when a change
lands below a registered observable (in practice a BasicEventElement that
observes a whole submodel, possibly another one), the payload is the
observable itself as that change's commit left it: the source attaches the
submodel's post-image to every element event, and the bridge extracts the
observable from it. The state never comes from a later read of the database,
so a lagging bridge still publishes each commit's own state. The cost is
event size in this mode only: on PostgreSQL the outbox rows of element events
carry the whole submodel (its reconstruction is shared with the index
maintainer, which needs it anyway). In the `change` perspective the sources do
not attach the post-image. In the `observable` perspective element events also
wait at the commit barrier until the index maintainer has applied their
commit, because a BasicEventElement can be added by an element write. The
`change` perspective holds only the element events of a commit that adds,
removes or changes a BasicEventElement (the source marks such a commit), so
ordinary element writes never wait (#248). `EVENT_PERSPECTIVE_CACHE`, which
switched an earlier cache for this case, is ignored with a warning.

### Importer Configuration

`cmd/importer` reads events **from** a broker and applies them **to** an AAS
environment, so its configuration mirrors the adapter's with the roles
reversed:

| Variable           | Required | Default         | Description                                                                 |
|--------------------|----------|-----------------|------------------------------------------------------------------------------|
| `SOURCE_TYPE`      | yes      | —               | Broker to consume from: `kafka` or `nats` (the brokers with an IN consumer). |
| `SOURCE_URL`       | yes      | —               | Broker connection URL (e.g. `nats://host:4222`, `host:9092`).                |
| `SOURCE_TOPIC`     | yes      | —               | Topic/subject to consume — the OUT adapter's `SINK_TOPIC`.                  |
| `TARGET_URL`       | yes      | —               | Root of the target BaSyx AAS environment API (serves `/shells`, `/submodels`, `/concept-descriptions`). |
| `CHECKPOINT_TYPE`  | no       | = `SOURCE_TYPE` | Checkpoint store backend. Must match `SOURCE_TYPE` — the store lives in the source broker. |
| `CHECKPOINT_TOPIC` | no       | store default   | Subject/topic/stream the consumer offset is stored in.                       |
| `LOG_LEVEL`        | no       | `info`          | Log verbosity: `debug`, `info`, `warn` or `error`.                           |

The apply client's transport tuning is optional: `APPLY_BASYX_TIMEOUT`
(default `10s`), `APPLY_BASYX_MAX_ATTEMPTS` (default `4`) and
`APPLY_BASYX_SUPPRESS_NOOP` (default `true`; the no-op write suppression that
terminates dual-adapter echo loops — set to `false` to disable it).

The checkpoint key is derived from the source and `TARGET_URL` together (a
hash of the URL, not the raw string — an importer's checkpoint key is not
human-readable), so two importer instances consuming the same `SOURCE_TOPIC`
into different `TARGET_URL`s (e.g. mirroring one source into a staging and a
DR environment) never share a consumer offset even when `CHECKPOINT_TOPIC` is
left at its default. **Upgrading an existing single-target deployment changes
its checkpoint key too** (the hash now folds in `TARGET_URL`, which it didn't
before), so the first restart after upgrading finds no prior checkpoint and
replays `SOURCE_TOPIC` from the beginning — safe (idempotent apply, echo
suppression) but not free.

## Message size

One event is one broker message, and a create/update event of a submodel carries the
whole submodel, so the broker's message limit is the limit for the largest submodel
(about 3.3 MB per 40,000 simple properties; roughly 12,000 properties already exceed
1 MB). Both sides of the connection have a limit and both must allow the event:

| Broker | Broker default | Producer side | Example stack (`deploy/compose`) |
|---|---|---|---|
| NATS | `max_payload` 1 MB (config file only, no CLI flag) | follows the server's `max_payload`, read on connect | `nats.conf`: `max_payload: 8MB` (the recommended ceiling) |
| Kafka | `message.max.bytes` about 1 MB | `SINK_KAFKA_MAX_MESSAGE_BYTES`, default 10 MiB (kafka-go itself would stop at 1 MiB) | broker 10 MiB (`KAFKA_MESSAGE_MAX_BYTES`) |
| MQTT | broker specific | none | Mosquitto `message_size_limit` (default 0 = protocol maximum); not checked by the adapter |

The effective limit is logged at startup (`server message size limit` for NATS, `producer message size limit` for Kafka). The mirror
deliberately **halts** on an event above the limit instead of skipping it: dropping a
create/update would leave every later element event or delete for that entity applied
to a mirror that never saw its base state. The log shows one `ERROR` line naming the
entity, change type, commit id, size, limit and the setting to raise, the process
exits and the checkpoint stays behind the change. Only the affected adapter process
stops (one per source entity).

To resume: raise the limit on the broker **and** on the producer (NATS `max_payload`;
Kafka `message.max.bytes` plus `SINK_KAFKA_MAX_MESSAGE_BYTES`; for a topic that already
exists also its `max.message.bytes`), then restart the adapter. It resumes from the
stored checkpoint and the stuck change goes through. For the HTTP sink an HTTP 413 from
the subscriber is reported with the same error type; that sink only logs and drops
(it has no checkpoint). Consumer-side limits (e.g. Kafka consumer fetch sizes) are
separate and not covered here.

The bundled in-cluster NATS subchart (`nats.enabled=true`) runs with the server default
`max_payload` of 1 MB; raise it through the subchart's `config` values if submodels can
exceed that.

## Deployment

Designed to run as a single container in Kubernetes. A Helm chart is provided for easy deployment alongside existing AAS infrastructure.

```sh
helm install aas-stream-adapter ./deploy/chart -f values.yaml
```

By default the chart expects Kafka and/or NATS to be externally managed and
reachable at `config.sink.url`. For quick-start/dev use, Kafka and NATS can
instead be deployed in-cluster via the bundled
[Strimzi Kafka Operator](https://strimzi.io/charts) and
[official NATS](https://nats-io.github.io/k8s/helm/charts) subcharts —
enable them with `--set kafka.enabled=true` / `--set nats.enabled=true`. MQTT
has no bundled subchart (no canonical, actively maintained community Helm
chart exists for it) and must always be an externally managed broker.
With `CHECKPOINT_TYPE=mqtt` (the default for the MQTT sink) the checkpoint is a
retained message, so run that broker with persistence (Mosquitto:
`persistence true`). A broker that loses its retained messages on a restart
makes the adapter take its next start for a first start: it starts live and
skips every change since its last checkpoint. Loading also relies on the broker
sending a retained message as part of a subscription, before any later publish
on the topic, which Mosquitto does. The adapter needs read and write on the
checkpoint topics.

## Event Format

Events follow the `EventPayload` of AAS Part 1 and are published as JSON. A
value change of a property inside a collection, delivered by the bridge for a
BasicEventElement `OnChange` that observes the collection:

```json
{
  "source": {
    "type": "ModelReference",
    "keys": [
      { "type": "Submodel", "value": "urn:ex:sm:swn" },
      { "type": "BasicEventElement", "value": "OnChange" }
    ]
  },
  "changeType": "https://fai2.cos.dfki.de/aas/ChangeType/Updated",
  "observableReference": {
    "type": "ModelReference",
    "keys": [
      { "type": "Submodel", "value": "urn:ex:sm:swn" },
      { "type": "SubmodelElementCollection", "value": "SoftwareNameplateInstance" }
    ]
  },
  "observableSemanticId": {
    "type": "ExternalReference",
    "keys": [{ "type": "GlobalReference", "value": "https://admin-shell.io/idta/SoftwareNameplate/1/0/SoftwareNameplateInstance" }]
  },
  "commitId": "1786386845_3",
  "timestamp": "2026-08-10T18:34:15.533Z",
  "payload": { "idShort": "SoftwareNameplateInstance", "modelType": "SubmodelElementCollection", "value": [ ... ] }
}
```

- **References** carry one key per level of the AAS hierarchy, each with its
  concrete key type; below a `SubmodelElementList` key the next key's value is
  the item's position.
- **`changeType`** (adapter extension) names what happened, from a fixed
  vocabulary: `.../Created`, `.../Updated`, `.../Deleted`, configurable through
  `AAS_EVENT_SEMID_CREATED`, `AAS_EVENT_SEMID_UPDATED` and
  `AAS_EVENT_SEMID_DELETED`. Part 1 gives the BasicEventElement no attribute
  that selects a kind of change, so a BasicEventElement reports all changes
  of its observed element and consumers filter on this field. The one
  exception follows the IDTA Discussion Paper "Understanding AAS Events": a
  BasicEventElement whose semanticId is a change-type IRI — one of the three
  above or `https://www.AAS.io/Event/{create,update,delete}` — reports only
  that kind of change.
- **`sourceSemanticId`** is the BasicEventElement's own semanticId, copied
  verbatim as a Reference, and omitted when it has none. The passthrough
  adapter has no BasicEventElement and emits neither `source` nor
  `sourceSemanticId`.
- **`observableSemanticId`** is the semanticId of the element
  `observableReference` names, as a Reference.
- **`commitId`** (adapter extension) identifies the database commit; all
  events of one commit share it.
- **`payload`** is the changed element after the change, embedded as a JSON
  object (see `PAYLOAD_ENCODING` for the Blob-typed alternatives); deletes
  carry none.

## Dependencies

- **[aas-go-sdk](https://github.com/FriedJannik/aas-go-sdk)** — Go types for the IDTA AAS V3.2 metamodel (`Submodel`, `AssetAdministrationShell`, `SubmodelElement`, etc.), used in event payloads
- **[basyx-go-components](https://github.com/eclipse-basyx/basyx-go-components/tree/main/database)** — PostgreSQL schema reference for the BaSyx Go backend (relevant for the WAL source adapter)

## Background

The [Asset Administration Shell](https://industrialdigitaltwin.org/) (Verwaltungsschale) is the IDTA standard for Digital Twins in industrial environments. This adapter is implementation-agnostic and works with any AAS backend that uses one of the supported databases.

## Contributing

This project uses GitLab tooling to manage issues, branches, and merge requests via `/gitlab`.

**First-time setup** (once per machine):

```sh
# Register the internal marketplace


# Apply
```

After installation, run `/gitlab-init` once in this repo to create labels and board columns, then use `/gitlab` for all issue and MR management.

### Testing

Unit tests are fast and need no external services:

```sh
go test ./...
```

Integration tests run the full pipeline against **real** MongoDB and Kafka
brokers started with [Testcontainers](https://golang.testcontainers.org/), so
they require a working **Docker** daemon. They are gated behind the
`integration` build tag and therefore excluded from the default `go test ./...`
run:

```sh
go test -tags=integration ./...
```

What they cover: the MongoDB change-stream → Kafka publish → Kafka checkpoint
path end-to-end (`cmd/adapter`), crash/resume via a round-tripped resume token,
and the compacted checkpoint topic round-trip (`internal/sink/kafka`). The NATS
path is present but skipped until the NATS publisher and checkpoint store
land.

> **Rancher Desktop / WSL:** if the Testcontainers *Ryuk* reaper fails to start
> (`"Started" matched 0 times`), set `TESTCONTAINERS_RYUK_DISABLED=true`. The
> tests terminate their own containers via `t.Cleanup`, so the reaper is not
> required.


