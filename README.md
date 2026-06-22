# AAS Stream Adapter

A lightweight event bridge that taps into database change streams of Asset Administration Shell (AAS) backends and forwards them to message brokers.

## Overview

AAS reference implementations (e.g. BaSyx) persist their data in document or relational databases. When AAS elements are created, updated, or deleted, the underlying database records the change — but application-level events can lose ordering guarantees under concurrent writes or horizontal scaling.

`aas-stream-adapter` solves this by attaching directly to the database change stream (MongoDB Change Streams, CouchDB `_changes` feed, PostgreSQL WAL). Changes are captured in database-guaranteed order and published to a configurable message broker.

```
MongoDB        ─┐
CouchDB        ├─→  aas-stream-adapter  ─→  NATS / MQTT / Kafka
PostgreSQL     ┘
```

This enables downstream consumers — such as a Neo4j graph mirror — to maintain a consistent, correctly-ordered view of the AAS model, which an AI agent can then query via Cypher without the multi-hop overhead of the AAS REST API.

## Supported Sources

| Source     | Mechanism                  | AAS Backend         |
|------------|----------------------------|---------------------|
| MongoDB    | Change Streams (oplog)     | BaSyx Java/Go       |
| CouchDB    | `_changes` feed            | BaSyx Python        |
| PostgreSQL | Logical replication (WAL)  | BaSyx Go services   |

BaSyx .NET ([eclipse-basyx/basyx-dotnet](https://github.com/eclipse-basyx/basyx-dotnet)) is intentionally not supported: it only implements AAS API v1 (one major version behind the v3 stack used everywhere else in this project) and ships no MongoDB-backed persistence, so there is no change stream for an adapter to listen to.

## Supported Sinks

| Sink  | Notes                        |
|-------|------------------------------|
| NATS  | Recommended (JetStream)      |
| MQTT  | Lightweight pub/sub          |
| Kafka | For existing Kafka deployments |

Each deployment connects exactly one source to one sink.

## Configuration

```yaml
source:
  type: mongodb        # mongodb | couchdb | postgres
  uri: mongodb://...

sink:
  type: nats           # nats | mqtt | kafka
  url: nats://...
```

## Deployment

Designed to run as a single container in Kubernetes. A Helm chart is provided for easy deployment alongside existing AAS infrastructure.

```sh
helm install aas-stream-adapter ./chart -f values.yaml
```

## Event Format

Events follow the IDTA AAS Part 1 metamodel structure and are published as JSON payloads:

```json
{
  "type": "ValueChanged",
  "source": "urn:example:asset-123",
  "time": "2026-06-16T10:00:00Z",
  "payload": { ... }
}
```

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
