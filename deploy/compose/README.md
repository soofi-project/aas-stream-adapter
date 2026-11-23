# Docker Compose Stack

Local development environment for **aas-stream-adapter** and its dependencies.
Each source profile brings up a complete AAS V3 runtime **and** its matching
database — there are no "raw database" profiles, since the adapter needs an AAS
runtime that actually populates the database so change events can be observed.

Source (database + AAS runtime) and sink (message broker) profiles can be freely
combined via the [`up.sh`](up.sh) wrapper.

## Prerequisites

- Docker 24+
- Docker Compose v2 (`docker compose` plugin)
- Bash 3+ (Windows Git-Bash is sufficient)

## Quick Start

```sh
# MongoDB + BaSyx Java V2 → NATS
./up.sh --source mongo --sink nats

# PostgreSQL + BaSyx Go Components → Kafka
./up.sh --source postgresql --sink kafka

# MongoDB + BaSyx Java V2 → NATS, plus the BasicEventElement-driven bridge
./up.sh --source mongo --sink nats --bridge

# Stop everything
./down.sh

# Stop and delete data volumes
./down.sh --volumes
```

All commands must be run from this directory. Configuration is read from the
[`.env`](.env) file — adjust versions, credentials, and ports there.

## Sources

Each source maps 1:1 to a database and its canonical BaSyx V3 runtime.
Aliases are accepted by `--source` for convenience.

| Profile             | Aliases (`--source`)                            | Database   | BaSyx Runtime              | Status            |
|---------------------|-------------------------------------------------|------------|----------------------------|-------------------|
| `aas-java-mongo`    | `java-mongo`, `java`, `mongo`                   | MongoDB    | BaSyx Java V2              | ready             |
| `aas-go-postgres`   | `go-postgres`, `go`, `postgresql`, `postgres`   | PostgreSQL | BaSyx Go Components (RC)   | preview           |

> **Status key:** *ready* — fully functional. *preview* — runs but gaps exist
> (see notes below).

### Notes on the preview profiles

- **`aas-go-postgres`** uses BaSyx Go Components v1.0.0-rc6. The profile is
  functionally complete (PostgreSQL, schema bootstrap via
  `basyxconfigurationservice-go`, single `aasenvironment-go` service with
  integrated registries/discovery). Will move to *ready* once 1.0 final is
  released.
- **Cold-start race in the `postgres-*` adapter overlays.** `aas-environment-go`
  ships no usable healthcheck (distroless, no probe binary), so the adapter
  containers can only `depends_on` its `service_started` state, not
  "schema migration done". On a fresh `up`, the adapter can occasionally win
  the race against `basyxconfigurationservice-go`'s schema migration and
  crash on startup; `restart: unless-stopped` recovers it automatically once
  the schema exists.

## Sinks

| Profile | Description                          |
|---------|--------------------------------------|
| `nats`  | NATS with JetStream                  |
| `mqtt`  | Eclipse Mosquitto                    |
| `kafka` | Confluent Kafka (KRaft, no ZooKeeper)|
| `http`  | HTTP REST push — **eventing**, no broker |

`nats`/`mqtt`/`kafka` are durable, checkpointed mirrors. `http` is different: an
**eventing / fire-and-forget** sink (IDTA HTTP REST push) with **no broker and no
checkpoint**. It has no standalone broker service — its receiver (`http-echo`,
which just logs every POST) is bundled in the `mongo-http` adapter overlay, so
`http` is only meaningful together with `--source mongo`.

## Services and Ports

Port ranges are chosen so that all source profiles can run in parallel without
collisions (Java `8xxx`, Go `809x`, infra `27017/5432`).

| Profile             | Service                  | Port  | Web UI / Endpoint                                |
|---------------------|--------------------------|-------|--------------------------------------------------|
| `aas-java-mongo`    | AAS Environment          | 8081  | http://localhost:8081                            |
|                     | AAS Registry             | 8083  | http://localhost:8083                            |
|                     | Submodel Registry        | 8082  | http://localhost:8082                            |
|                     | AAS Discovery            | 9100  | http://localhost:9100                            |
|                     | Submodel Service         | 8087  | http://localhost:8087                            |
|                     | MongoDB                  | 27017 | mongo-express → http://localhost:8084            |
|                     | AAS GUI                  | 18099 | http://localhost:18099 — browser + editor       |
| `aas-go-postgres`   | AAS Environment (Go)     | 8091  | http://localhost:8091                            |
|                     | PostgreSQL               | 5432  | Adminer → http://localhost:8085                   |
|                     | PostgreSQL replica (adapter) | 5433 | started with a PostgreSQL adapter or bridge  |
|                     | AAS GUI                  | 18099 | http://localhost:18099 — browser + editor       |
| `nats`              | NATS                     | 4222  | Monitoring → http://localhost:8222                |
| `mqtt`              | Mosquitto                | 1883  | WebSocket → localhost:9001                        |
| `kafka`             | Kafka                    | 9093  | AKHQ → http://localhost:8086                      |
| `http`†             | http-echo (receiver)     | 8089  | logs POSTs → `docker logs -f aas-http-echo`       |

† `http-echo` is part of the `mongo-http` and `postgres-http` adapter overlays,
not a standalone broker profile — it starts with `--source mongo --sink http` or
`--source postgresql --sink http`.

### Web UIs

Lightweight web UIs are started automatically with their parent profile — no
extra configuration needed.

| UI             | Profile             | Port  | Default Login                            |
|----------------|---------------------|-------|------------------------------------------|
| AAS GUI        | `aas-java-mongo` / `aas-go-postgres` | 18099 | none — browse & edit AAS data in-browser |
| mongo-express  | `aas-java-mongo`    | 8084  | read from `.env` (`MONGODB_ROOT_*`)      |
| Adminer        | `aas-go-postgres`   | 8085  | enter on login page (system: PostgreSQL) |
| AKHQ           | `kafka`             | 8086  | none (read-only browse)                  |

**Adminer login:** select "PostgreSQL" as system, use `postgresql` as server,
and the credentials from `.env` (`POSTGRES_USER` / `POSTGRES_PASSWORD`).

### AAS GUI

The [Eclipse BaSyx AAS GUI](https://github.com/eclipse-basyx/basyx-java-gui)
(`http://localhost:18099`) provides a graphical browser for all loaded AAS
structures — shells, submodels, concept descriptions, and their elements. It
also includes a **built-in editor** that lets you modify property values, add
submodel elements, and trigger changes that the adapter or bridge will pick up
in real time.

### Broker Monitoring

When running with a sink profile, the broker's web UI lets you inspect messages
as they pass through:

| Sink   | UI          | Port  | What you can see                        |
|--------|-------------|-------|-----------------------------------------|
| `kafka`| AKHQ        | 8086  | Browse topics, view message payloads    |
| `mqtt` | MQTTUI      | 8088  | Subscribe to topics, inspect live MQTT  |
| `nats` | NATS monitor| 8222  | Server metrics and account stats        |
| `http` | http-echo   | 8089  | `docker logs -f aas-http-echo` oder curl direkt – jeder POST wird als JSON geloggt |

For a full agent-platform setup with end-to-end monitoring (including
OpenWebUI, LiteLLM, and LangGraph agents) see the
[**soofi-agent**](<internal-gitlab>) project.

## AASX Files

AASX files placed in the [`aasx/`](aasx) directory are automatically mounted
into the BaSyx Java AAS Environment (`aas-java-mongo` profile) and loaded on
startup. The Go profile consumes them via the BaSyx Go
`GENERAL_AAS_PRECONFIG_PATHS` environment variable for manual Go-side
preconfiguration.

## Submodel Service

Unlike the repository services, `submodel-service` (`aas-java-mongo` profile)
hosts exactly **one** fixed submodel, loaded on startup from
[`submodels/submodel.json`](submodels/submodel.json) and persisted to the
`submodel-service` MongoDB collection. There is no equivalent `aas-service`
profile — BaSyx ships no off-the-shelf Docker image for it.

## Adapter

Each source+sink combination has a dedicated overlay file that adds the three
adapter services (one per AAS entity: `aas`, `submodel`, `conceptdescription`).
The overlay services carry no `profiles:` key — they always start when the
overlay is included. `up.sh` selects the right overlay automatically. All
overlay files define the same three container names, so only **one** overlay
can ever be active per invocation: if you pass multiple `--source`/`--sink`
flags, `up.sh` wires the first source+sink combo it finds (priority
kafka > nats > mqtt > http per source, sources tried in the order given) and
prints a note that the rest were skipped — rerun with a single `--source`/
`--sink` to bring up another combo.

| Source       | Sink  | Overlay file                                    | Status |
|--------------|-------|-------------------------------------------------|--------|
| `aas-java-mongo` | `nats`  | `docker-compose.adapter.mongo-nats.yml`   | ready  |
| `aas-java-mongo` | `kafka` | `docker-compose.adapter.mongo-kafka.yml`  | ready  |
| `aas-java-mongo` | `mqtt`  | `docker-compose.adapter.mongo-mqtt.yml`   | ready  |
| `aas-java-mongo` | `http`  | `docker-compose.adapter.mongo-http.yml`   | ready  |
| `aas-go-postgres` | `nats`  | `docker-compose.adapter.postgres-nats.yml`  | preview |
| `aas-go-postgres` | `kafka` | `docker-compose.adapter.postgres-kafka.yml` | preview |
| `aas-go-postgres` | `mqtt`  | `docker-compose.adapter.postgres-mqtt.yml`  | preview |
| `aas-go-postgres` | `http`  | `docker-compose.adapter.postgres-http.yml`  | preview |

The **bridge** overlay (`docker-compose.bridge.mongo-nats.yml`, see
[Bridge](#bridge-basiceventelement-driven)) is additive: it defines its own
service names, so it stacks on top of an adapter overlay instead of replacing
it.

The `mongo-http` overlay is the odd one out: besides the three adapters it also
bundles the `http-echo` receiver (the POST target), and the adapters run the
**eventing** path (fire-and-forget, no checkpoint) rather than the mirror path.

Adapter environment variables (set in the overlay files):

| Variable           | Description                                      |
|--------------------|--------------------------------------------------|
| `SOURCE_TYPE`      | Source backend: `mongodb` or `postgresql`        |
| `SOURCE_ENTITY`    | AAS entity type: `aas`, `submodel`, `conceptdescription` |
| `SOURCE_URI`       | MongoDB connection URI (mongodb) or PostgreSQL query DSN (postgresql) — both from `.env` |
| `SOURCE_AAS_COLLECTION`, `SOURCE_SM_COLLECTION`, `SOURCE_CD_COLLECTION` | Override the watched MongoDB collection of the AAS, submodel and concept-description source. Defaults: `aas-repo`, `submodel-repo`, `cd-repo`. MongoDB only — no effect on the PostgreSQL adapters (fixed tables). |
| `SOURCE_COLLECTION` | Alias for the setting of the entity named by `SOURCE_ENTITY`; it never reaches the other entities. For the standalone BaSyx `submodel-service` (collection `submodel-service`) use `SOURCE_SM_COLLECTION=submodel-service`, or `SOURCE_COLLECTION=submodel-service` with `SOURCE_ENTITY=submodel`. The bridge always has `SOURCE_ENTITY=submodel`, so the alias is its submodel collection; its AAS and concept-description sources keep their defaults unless `SOURCE_AAS_COLLECTION` / `SOURCE_CD_COLLECTION` are set. Setting both the alias and the entity's own variable to different values is a startup error with MongoDB. |
| *(none)* — MongoDB pre-images | The MongoDB `aas`/`submodel`/`conceptdescription` sources **require** change-stream pre-images and enable them on the watched collection at startup (`changeStreamPreAndPostImages`, `collMod`/`createCollection` privilege, MongoDB 6.0 or newer). Without them an event's value would have to be read back when it is fetched, which returns the state of now, not of the commit, and values are lost under concurrent writes. A source that cannot enable them exits with an error naming the missing privilege. MongoDB expires pre-images by TTL independent of any reader; an adapter that was down longer than the retention and resumes over an expired image stops with an error (at open or on the first read) instead of publishing a stale value; in a bridge, that ends the whole process, not only the affected source, and has to be restarted from a reset checkpoint plus a fresh snapshot by the consumer. The same applies to the first start on a collection that already holds writes, if the stored checkpoint predates the moment pre-images were enabled. The former `SOURCE_MONGO_PRE_IMAGES` variable is rejected at startup. |
| `SINK_TYPE`        | Sink backend: `nats`, `mqtt`, `kafka`, `http`    |
| `SINK_URL`         | Broker URL (e.g. `nats://nats:4222`) or, for `http`, the target endpoint (e.g. `http://http-echo:8080`) |
| `SINK_TOPIC`       | Target topic / subject (ignored by `http`)       |
| `PAYLOAD_ENCODING` | Encoding: `json` or `json+blob`                  |
| `SINK_MQTT_QOS`    | MQTT QoS level (0, 1, 2 — default: 1, MQTT only)|
| `SINK_HTTP_TIMEOUT` | Per-request timeout, Go duration (default `10s`, http only) |
| `SINK_HTTP_MAX_ATTEMPTS` | Total POST attempts incl. retries on 429/5xx (default `4`, http only) |
| `SINK_KAFKA_MAX_MESSAGE_BYTES` | Largest message the Kafka producer sends, in bytes (default `10485760`, kafka only). See [Message size](../../README.md#message-size) |
| `CHECKPOINT_TYPE`  | Checkpoint backend (defaults to `SINK_TYPE`; **not set for `http`** — eventing has no checkpoint) |
| `CHECKPOINT_TOPIC` | Checkpoint topic/bucket prefix (broker default when empty) |
| `LOG_LEVEL`        | Log verbosity: `debug`, `info`, `warn`, `error`  |
| `SOURCE_REPLICA_URI` | PostgreSQL only, required: DSN of the process's **replica database**. Every WAL change is applied to it in commit order, and each commit's events are read from it inside the transaction that applies the commit, so an event carries the state of its commit rather than the primary's state by the time the adapter gets to it. One database per process (a replica stands at one WAL position): the overlays use `replica_aas`, `replica_submodel`, `replica_conceptdescription` and `replica_bridge` on the dedicated `postgresql-replica` instance (host port 5433), each migrated by a `basyx-config-go-replica-*` run at the primary's BaSyx Go version — the adapter refuses a version mismatch. The replica's role needs ownership of its tables and `GRANT SET ON PARAMETER session_replication_role TO <role>` (PostgreSQL 15+) or superuser. Connect directly or through a session-pooling proxy, never a transaction-pooling one: the replication role and the startup checks are per connection. At first start the adapter seeds the replica from an exported snapshot (about four minutes and 9 GiB at 40k shells) and logs `postgres: replica ready` |
| `SOURCE_REPLICA_RESEED` | `1` permits re-seeding a replica that cannot resume — lost or reset replica, dropped slot, a replica from another cluster or behind its slot. Changes committed in between produce **no** events, so without the flag the adapter refuses to start in these cases |
| `SOURCE_CONTENT_READ` | `replica` (default) or `live`. `live` reads content and identity from the primary at processing time — the read-back the replica removes: a lagging adapter publishes later values, renamed paths, and stops on a commit whose submodel is gone. Measurement mode for the ordering evaluation's degraded arm; the adapter logs a warning. The former `IDENTITY_INDEX` / `IDENTITY_INDEX_DIR` are rejected at startup |

## Bridge (BasicEventElement-driven)

`cmd/bridge` is the model-driven counterpart to the adapter: instead of
mirroring every change, it publishes only what a `BasicEventElement` in a
submodel subscribes to, addressed at the `messageTopic` the element declares.
Its overlay (`docker-compose.bridge.mongo-nats.yml`) adds a single
`bridge-submodel` service and can be combined with the adapter overlay — the
service/container names are distinct:

```sh
./up.sh --source mongo --sink nats --bridge
```

The bridge understands the same environment variables as the adapter
(`SOURCE_ENTITY` must be `submodel`; `SINK_TOPIC` is only the fallback for
registrations without a `messageTopic`), plus:

| Variable                | Description                                          |
|-------------------------|------------------------------------------------------|
| `INDEX_CHECKPOINT_PATH` | File path where the route-index maintainer persists its change-stream position (default `data/route-index-checkpoint`; the overlay mounts the `bridge-data` volume at `/data`) |

The overlay pins `CHECKPOINT_TOPIC` to `aas-stream-bridge-checkpoints` so the
bridge's pipeline checkpoint never collides with `adapter-submodel`'s (both
share the source name `mongodb-submodel` and would otherwise use the same key
in the shared default bucket).

## File layout

The base infrastructure is split per backend into separate files, merged
together by Compose [`include`](https://docs.docker.com/compose/multiple-compose-files/include/)
from the root `docker-compose.yml`. `include` merges all listed files into one
model **before** profiles are evaluated, so the profile gating and the
`up.sh`/`docker compose -f docker-compose.yml …` commands are unchanged — the
single base file transparently pulls in the whole stack.

| File                                  | Contents                                                        |
|---------------------------------------|-----------------------------------------------------------------|
| `docker-compose.yml`                  | Root: `name`, the `include` list, and the `aas-network` network  |
| `docker-compose.database.mongo.yml`   | MongoDB + BaSyx Java V2 + mongo-express (`aas-java-mongo`)        |
| `docker-compose.database.postgres.yml` | PostgreSQL + BaSyx Go Components + Adminer (`aas-go-postgres`)    |
| `docker-compose.broker.nats.yml`      | NATS (`nats`)                                                     |
| `docker-compose.broker.mqtt.yml`      | Mosquitto + MQTTUI (`mqtt`)                                       |
| `docker-compose.broker.kafka.yml`     | Kafka + AKHQ (`kafka`)                                            |

The **adapter** combos are *not* part of the `include` — they stay as `-f`
overlays (`docker-compose.adapter.mongo-*.yml`, see [Adapter](#adapter) above).
The overlays share the same service names (`adapter-aas`, …) and must be
selected one per run, which is exactly what `-f` provides. Conceptually:
`include` = the fixed environment (databases + brokers), overlay = the one
adapter combo under test.

## Manual docker compose

`up.sh` / `down.sh` are thin wrappers around `docker compose`. To run commands
manually, pass the base file plus the adapter overlay and the matching profiles
(the base `docker-compose.yml` pulls in the per-backend files via `include`):

```sh
# MongoDB + BaSyx Java V2 → NATS (with adapter)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.mongo-nats.yml \
  --profile aas-java-mongo --profile nats \
  up -d

# MongoDB + BaSyx Java V2 → Kafka (with adapter)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.mongo-kafka.yml \
  --profile aas-java-mongo --profile kafka \
  up -d

# MongoDB + BaSyx Java V2 → MQTT (with adapter)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.mongo-mqtt.yml \
  --profile aas-java-mongo --profile mqtt \
  up -d

# MongoDB + BaSyx Java V2 → HTTP REST (eventing; bundles the http-echo receiver)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.mongo-http.yml \
  --profile aas-java-mongo \
  up -d

# PostgreSQL + BaSyx Go Components → NATS (with adapter)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.postgres-nats.yml \
  --profile aas-go-postgres --profile nats \
  up -d

# PostgreSQL + BaSyx Go Components → Kafka (with adapter)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.postgres-kafka.yml \
  --profile aas-go-postgres --profile kafka \
  up -d

# PostgreSQL + BaSyx Go Components → MQTT (with adapter)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.postgres-mqtt.yml \
  --profile aas-go-postgres --profile mqtt \
  up -d

# PostgreSQL + BaSyx Go Components → HTTP REST (eventing; bundles the http-echo receiver)
docker compose \
  -f docker-compose.yml \
  -f docker-compose.adapter.postgres-http.yml \
  --profile aas-go-postgres \
  up -d

# Infrastructure only (no adapter)
docker compose -f docker-compose.yml --profile aas-java-mongo --profile nats up -d

# Tear down (all profiles)
docker compose -f docker-compose.yml down --remove-orphans
```
