# Docker Compose Stack

Local development environment for **aas-stream-adapter** and its dependencies.
Each database and message broker runs behind a Compose **profile**, so you only
start what you need.

## Prerequisites

- Docker 24+
- Docker Compose v2 (`docker compose` plugin)

## Quick Start

```sh
# Start MongoDB + NATS
./up.sh --source mongo --sink nats

# Start the full BaSyx Java stack (MongoDB backend) + Kafka
./up.sh --source aas-java-mongo --sink kafka

# Stop everything
./down.sh

# Stop and delete data volumes
./down.sh --volumes
```

All commands must be run from this directory. Configuration is read from the
[`.env`](.env) file — adjust versions, credentials, and ports there.

## Profiles

The stack is split into **sources** (databases / AAS backends) and **sinks**
(message brokers). At least one source or sink is required.

### Sources

| Profile         | Description                                          |
|-----------------|------------------------------------------------------|
| `mongo`         | MongoDB only                                         |
| `aas-java-mongo`| BaSyx Java services (Environment, Registries, Discovery) + MongoDB |
| `couchdb`       | CouchDB                                              |
| `postgresql`    | PostgreSQL                                           |

### Sinks

| Profile | Description                          |
|---------|--------------------------------------|
| `nats`  | NATS with JetStream                  |
| `mqtt`  | Eclipse Mosquitto                    |
| `kafka` | Confluent Kafka (KRaft, no ZooKeeper)|

Profiles can be freely combined — the adapter connects exactly one source to one
sink.

## Services and Ports

| Profile         | Service            | Port  | Web UI / Endpoint                       |
|-----------------|--------------------|-------|-----------------------------------------|
| `mongo`         | MongoDB            | 27017 | mongo-express → http://localhost:8084   |
| `aas-java-mongo`| AAS Environment    | 8081  | http://localhost:8081                   |
|                 | AAS Registry       | 8083  | http://localhost:8083                   |
|                 | Submodel Registry  | 8082  | http://localhost:8082                   |
|                 | AAS Discovery      | 9100  | http://localhost:9100                   |
|                 | MongoDB            | 27017 | mongo-express → http://localhost:8084   |
| `couchdb`       | CouchDB            | 5984  | Fauxton → http://localhost:5984/_utils  |
| `postgresql`    | PostgreSQL         | 5432  | Adminer → http://localhost:8085         |
| `nats`          | NATS               | 4222  | Monitoring → http://localhost:8222      |
| `mqtt`          | Mosquitto          | 1883  | WebSocket → localhost:9001              |
| `kafka`         | Kafka              | 9093  | AKHQ → http://localhost:8086            |

### Web UIs

The following lightweight web UIs are included automatically when their parent
profile is started — no extra configuration needed:

| UI             | Covers       | Port | Default Login                          |
|----------------|--------------|------|----------------------------------------|
| mongo-express  | MongoDB      | 8084 | read from `.env` (MONGODB_ROOT_*)      |
| Adminer        | PostgreSQL   | 8085 | enter on login page (system: PostgreSQL)|
| Fauxton        | CouchDB      | 5984 | read from `.env` (COUCHDB_USER/PASSWORD)|
| AKHQ           | Kafka        | 8086 | none (read-only browse)                |

**Adminer login:** select "PostgreSQL" as system, use `postgresql` as server,
and the credentials from `.env` (`POSTGRES_USER` / `POSTGRES_PASSWORD`).

## AASX Files

AASX files placed in the [`aasx/`](aasx) directory are automatically mounted
into the BaSyx AAS Environment (`aas-java-mongo` profile) and loaded on startup.

## Manual docker compose

`up.sh` / `down.sh` are thin wrappers around `docker compose`. To run commands
manually:

```sh
docker compose -f docker-compose.yml --profile mongo --profile nats up -d
docker compose -f docker-compose.yml down --remove-orphans
```
