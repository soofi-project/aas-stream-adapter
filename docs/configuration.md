# Configuration

`cmd/adapter` and `cmd/bridge` are configured through environment variables
(12-factor style). The only file is the bridge's optional
[sink map](bridge.md#sink-map). The importer has its own settings, see
[importer.md](importer.md).

All settings are read once at startup and validated. The process refuses to
start on an invalid configuration. Some settings that do not apply are reported
with a warning:

- a source setting the configured source ignores (a PostgreSQL setting on a
  MongoDB source, and the reverse),
- a bridge setting on `cmd/adapter`,
- `READY_FILE` on `cmd/bridge`,
- `AAS_REPO_URL` and `SM_REPO_URL`, which no binary reads.

## Prerequisites on the database

**MongoDB** (BaSyx Java V2, BaSyx Go with MongoDB):

- MongoDB 6.0 or newer, running as a replica set (change streams need the
  oplog).
- Change-stream pre-images are required. The source enables
  `changeStreamPreAndPostImages` on the watched collection at startup, so its
  user needs the `collMod` / `createCollection` privilege; without it the
  source exits with an error naming the missing privilege. Without pre-images an
  event's value would have to be read back later, which returns the state of
  now rather than that of the commit.
- MongoDB expires pre-images by TTL, independent of any reader. An adapter that
  was down longer than the retention and resumes over an expired image stops
  with an error instead of publishing a stale value. In a bridge that ends the
  whole process. Recovery is a reset checkpoint plus a fresh snapshot on the
  consumer side. The same applies to the first start on a collection that
  already holds writes if the stored checkpoint predates the moment pre-images
  were enabled.

**PostgreSQL** (BaSyx Go): `wal_level=logical`, free replication slots and WAL
senders, and a replica database per process. See [postgresql.md](postgresql.md).

## Variables

| Variable            | Required | Default       | Description |
|---------------------|----------|---------------|-------------|
| `SOURCE_TYPE`       | yes      | —             | Backend database: `mongodb` or `postgresql`. |
| `SOURCE_ENTITY`     | yes      | —             | AAS entity to watch: `aas`, `submodel` or `conceptdescription`. The bridge requires `submodel`. |
| `SOURCE_URI`        | yes      | —             | Backend connection string (e.g. `mongodb://user:pass@host:27017/db`), or the PostgreSQL DSN of the primary. |
| `SOURCE_DATABASE`   | no       | derived       | MongoDB only: database name. Empty: derived from the URI / source default. |
| `SOURCE_AAS_COLLECTION`, `SOURCE_SM_COLLECTION`, `SOURCE_CD_COLLECTION` | no | source default | MongoDB collection of the AAS, submodel and concept-description source (defaults `aas-repo`, `submodel-repo`, `cd-repo`). The bridge runs all three sources in one process, so each has its own setting. For the standalone BaSyx `submodel-service` use `SOURCE_SM_COLLECTION=submodel-service`. Ignored with PostgreSQL (fixed tables). |
| `SOURCE_COLLECTION` | no       | source default| Alias for the setting of the entity named by `SOURCE_ENTITY` (for the bridge: the submodel collection). Never applies to the other entities. If both are set to different values, the process refuses to start (MongoDB only). |
| `SOURCE_REPLICA_URI` | PostgreSQL | —          | DSN of the replica database the PostgreSQL source applies every commit to and reads event content from. See [postgresql.md](postgresql.md#replica-database). Ignored with MongoDB. |
| `SOURCE_REPLICA_RESEED` | no    | unset         | PostgreSQL only: `1` permits re-seeding a replica that cannot resume from its slot (slot dropped or invalidated, replica lost, restored from an older copy or seeded from another cluster). Changes committed between the replica's last position and the new seed produce no events, so the adapter never re-seeds on its own. |
| `SOURCE_CONTENT_READ` | no      | `replica`     | PostgreSQL only: `replica` reads event content from the replica as the commit left it. `live` reads the primary at processing time and publishes the state of now; it exists for measurements and must not be used in a deployment. |
| `SINK_TYPE`         | yes, unless `SINKS_FILE` | — | Sink: `nats`, `mqtt`, `kafka`, or `http` (`cmd/adapter` only; the bridge rejects it). Must stay unset with `SINKS_FILE`. |
| `SINK_URL`          | yes, unless `SINKS_FILE` | — | Broker connection URL (e.g. `nats://host:4222`), or for `http` the endpoint every event is POSTed to. Credentials in the URL are redacted in logs. |
| `SINK_TOPIC`        | no       | sink default  | Subject/topic/stream to publish to. Empty: the sink's default. Ignored by `http`. For the bridge it is only the fallback for registrations without a `messageTopic`. |
| `SINKS_FILE`        | no       | unset         | `cmd/bridge` only: path of the [sink map](bridge.md#sink-map). Replaces `SINK_TYPE`, `SINK_URL` and `SINK_TOPIC`. |
| `SINK_MQTT_QOS`     | no       | `1`           | MQTT sink only: QoS `0`, `1` or `2`. `0` is at-most-once. |
| `SINK_HTTP_TIMEOUT` | no       | `10s`         | HTTP sink only: timeout of one POST, a Go duration. |
| `SINK_HTTP_MAX_ATTEMPTS` | no  | `4`           | HTTP sink only: POST attempts per event, retries included. A network error, 429 or 5xx is retried with backoff; `Retry-After` is honoured up to 5 s. |
| `SINK_KAFKA_MAX_MESSAGE_BYTES` | no | `10485760` | Kafka sink only: largest message the producer sends, in bytes. Must not exceed the broker's `message.max.bytes`. See [Message size](deployment.md#message-size). |
| `CHECKPOINT_TYPE`   | no       | = `SINK_TYPE` | Checkpoint store backend (`nats`/`mqtt`/`kafka`). The store lives in the broker, so it defaults to the sink's broker. Must stay unset for `http`, which keeps no checkpoint. |
| `CHECKPOINT_TOPIC`  | no       | store default | Subject/topic/stream checkpoints are stored in. Empty: the checkpoint store's default. The adapter's checkpoint key is the source kind only (e.g. `mongodb-submodel-repo`), so two adapter deployments that share a broker must each set their own `CHECKPOINT_TOPIC`, or one resumes from the other's position. The bridge's keys carry a `-bridge` suffix and do not collide with an adapter's. |
| `PAYLOAD_ENCODING`  | no       | `json`        | Wire encoding of the event payload: `json`, `json+string`, `json+base64` or `json+blob`. See [events.md](events.md#payload-encoding). |
| `AAS_EVENT_SEMID_CREATED`, `AAS_EVENT_SEMID_UPDATED`, `AAS_EVENT_SEMID_DELETED` | no | built-in IRIs | Override the `changeType` vocabulary, see [events.md](events.md#fields). |
| `EVENT_PERSPECTIVE` | no       | `change`      | `cmd/bridge` only: what is delivered per matched BasicEventElement, `change` or `observable`. See [Event perspectives](bridge.md#event-perspectives). |
| `INDEX_CHECKPOINT_PATH` | no   | `data/route-index-checkpoint` | `cmd/bridge` only: file in which the registration index maintainer persists its stream position. The container image sets `/data/route-index-checkpoint`; mount a volume at `/data` to keep it across restarts. |
| `ROUTE_INDEX_BARRIER_TIMEOUT` | no | `5` | `cmd/bridge` only: whole seconds an event held at the commit barrier waits for the registration index. See [Commit barrier](bridge.md#commit-barrier). |
| `ROUTE_INDEX_DELETE_BARRIER_TIMEOUT` | no | `5` | `cmd/bridge` only: whole seconds the index keeps a deleted submodel's registrations until the pipeline has routed that commit. See [Commit barrier](bridge.md#commit-barrier). |
| `READY_FILE`        | no       | unset         | `cmd/adapter` only: path of a marker file, see [Readiness](#readiness). |
| `EVENT_METRICS`     | no       | `off`         | Per-event timing spans: `off` or `log`. `log` emits one structured line per pipeline phase at level `info`; `off` costs nothing on the hot path. |
| `LOG_LEVEL`         | no       | `info`        | Log verbosity: `debug`, `info`, `warn` or `error`. `EVENT_METRICS=log` needs `info` or lower, or the spans are recorded and then dropped. |

Enum values (`*_TYPE`, `SOURCE_ENTITY`, `PAYLOAD_ENCODING`, `EVENT_PERSPECTIVE`,
`EVENT_METRICS`, `LOG_LEVEL`) are matched case-insensitively, and surrounding
whitespace is trimmed from every value.

Removed settings are reported with an explanation rather than silently
ignored: `SOURCE_MONGO_PRE_IMAGES` (pre-images are now required) stops a MongoDB
source at startup, and `IDENTITY_INDEX` / `IDENTITY_INDEX_DIR` (replaced by the
replica) stop a PostgreSQL source; elsewhere they are warned about.
`EVENT_PERSPECTIVE_CACHE` is ignored with a warning.

`EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES` and `SOURCE_CONTENT_READ=live` exist only
for measurements. They lose or falsify values; never set them in a deployment.

## Example

```sh
export SOURCE_TYPE=mongodb
export SOURCE_ENTITY=aas
export SOURCE_URI="mongodb://localhost:27017/aas"
export SINK_TYPE=nats
export SINK_URL="nats://localhost:4222"
```

One adapter process watches one entity. To mirror a complete AAS environment,
run three adapters (`aas`, `submodel`, `conceptdescription`), as the Compose
stack does. The Helm chart deploys one adapter per release
(`config.source.entity`).

## Readiness

With `READY_FILE` set, `cmd/adapter` writes the marker file once its source is
observing changes and removes it at start and at shutdown:

- PostgreSQL: the replica is resumed or seeded and its replication slot exists;
- MongoDB: the change stream is open.

`adapter healthcheck` exits 0 while the file exists, for a container health
check defined by the consumer. The marker means changes are no longer missed:
PostgreSQL retains the WAL from slot creation, MongoDB opens the stream at "now"
on a first start. A producer that writes before that point may not be observed,
because there is no initial snapshot. On a read-only root filesystem, point it
at a tmpfs or volume.
