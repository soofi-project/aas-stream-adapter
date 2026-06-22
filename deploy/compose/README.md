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

# CouchDB + BaSyx Python SDK Server → MQTT
./up.sh --source couchdb --sink mqtt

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
| `aas-python-couchdb`| `python-couchdb`, `python`, `couchdb`           | CouchDB    | BaSyx Python SDK Server    | preview (see #52) |

> **Status key:** *ready* — fully functional. *preview* — runs but gaps exist
> (see notes below). *preview (see #52)* — see task #52 for follow-up.

### Notes on the preview profiles

- **`aas-go-postgres`** uses BaSyx Go Components v1.0.0-rc6. The profile is
  functionally complete (PostgreSQL, schema bootstrap via
  `basyxconfigurationservice-go`, single `aasenvironment-go` service with
  integrated registries/discovery). Will move to *ready* once 1.0 final is
  released.
- **`aas-python-couchdb`** ships the BaSyx Python SDK Server alongside
  CouchDB. Note that the official Docker image currently serves AAS/Submodel
  data from a LocalFileBackend (JSON files under `/storage`), **not** from
  CouchDB itself. The CouchDB container is provided so adapter source-side
  tests against CouchDB `_changes` are possible, but it is not auto-populated
  by the BaSyx Python server today. Resolving this gap (custom entrypoint,
  sidecar, alternative runtime) is tracked in task #52.

## Sinks

| Profile | Description                          |
|---------|--------------------------------------|
| `nats`  | NATS with JetStream                  |
| `mqtt`  | Eclipse Mosquitto                    |
| `kafka` | Confluent Kafka (KRaft, no ZooKeeper)|

## Services and Ports

Port ranges are chosen so that all source profiles can run in parallel without
collisions (Java `8xxx`, Go `809x`, Python `807x`, infra `27017/5432/5984`).

| Profile             | Service                  | Port  | Web UI / Endpoint                                |
|---------------------|--------------------------|-------|--------------------------------------------------|
| `aas-java-mongo`    | AAS Environment          | 8081  | http://localhost:8081                            |
|                     | AAS Registry             | 8083  | http://localhost:8083                            |
|                     | Submodel Registry        | 8082  | http://localhost:8082                            |
|                     | AAS Discovery            | 9100  | http://localhost:9100                            |
|                     | Submodel Service         | 8087  | http://localhost:8087                            |
|                     | MongoDB                  | 27017 | mongo-express → http://localhost:8084            |
| `aas-go-postgres`   | AAS Environment (Go)     | 8091  | http://localhost:8091                            |
|                     | PostgreSQL               | 5432  | Adminer → http://localhost:8085                   |
| `aas-python-couchdb`| BaSyx Python Server       | 8071  | http://localhost:8071/api/v3.0/                   |
|                     | CouchDB                  | 5984  | Fauxton → http://localhost:5984/_utils            |
| `nats`              | NATS                     | 4222  | Monitoring → http://localhost:8222                |
| `mqtt`              | Mosquitto                | 1883  | WebSocket → localhost:9001                        |
| `kafka`             | Kafka                    | 9093  | AKHQ → http://localhost:8086                      |

### Web UIs

Lightweight web UIs are started automatically with their parent profile — no
extra configuration needed.

| UI             | Profile             | Port | Default Login                            |
|----------------|---------------------|------|------------------------------------------|
| mongo-express  | `aas-java-mongo`    | 8084 | read from `.env` (`MONGODB_ROOT_*`)      |
| Adminer        | `aas-go-postgres`   | 8085 | enter on login page (system: PostgreSQL) |
| Fauxton        | `aas-python-couchdb`| 5984 | read from `.env` (`COUCHDB_USER/PASSWORD`) |
| AKHQ           | `kafka`             | 8086 | none (read-only browse)                  |

**Adminer login:** select "PostgreSQL" as system, use `postgresql` as server,
and the credentials from `.env` (`POSTGRES_USER` / `POSTGRES_PASSWORD`).

## AASX Files

AASX files placed in the [`aasx/`](aasx) directory are automatically mounted
into the BaSyx Java AAS Environment (`aas-java-mongo` profile) and loaded on
startup. The Go and Python profiles do not yet consume this directory — see
task #52 for the Python profile and the BaSyx Go `GENERAL_AAS_PRECONFIG_PATHS`
environment variable for manual Go-side preconfiguration.

## Submodel Service

Unlike the repository services, `submodel-service` (`aas-java-mongo` profile)
hosts exactly **one** fixed submodel, loaded on startup from
[`submodels/submodel.json`](submodels/submodel.json) and persisted to the
`submodel-service` MongoDB collection. There is no equivalent `aas-service`
profile — BaSyx ships no off-the-shelf Docker image for it (see story #53).

## Adapter Status

The compose stack provides the infrastructure (databases, AAS runtimes, message
brokers). The adapter itself (source adapters, sink publishers, composition
root in `cmd/adapter/main.go`) is still being implemented — see the open tasks
under story [#8 "Docker Compose Example Stack"][story-8] and story
[#46 "Application Wiring & Configuration"][story-46].

End-to-end smoke tests of the adapter against this stack will be possible once
the source/sink implementations land. Until then, the stack is exercised by the
unit tests under `internal/...`.

[story-8]:  <internal-gitlab>
[story-46]: <internal-gitlab>

## Manual docker compose

`up.sh` / `down.sh` are thin wrappers around `docker compose`. To run commands
manually, use the canonical profile names (`aas-java-mongo`,
`aas-go-postgres`, `aas-python-couchdb`):

```sh
docker compose -f docker-compose.yml --profile aas-java-mongo --profile nats up -d
docker compose -f docker-compose.yml down --remove-orphans
```
