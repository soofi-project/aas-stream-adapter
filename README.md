# AAS Stream Adapter

Publishes the changes of an Asset Administration Shell (AAS) server as events, read
from the change log of its database. The adapter attaches to MongoDB change
streams or PostgreSQL logical replication behind an
[Eclipse BaSyx](https://eclipse.dev/basyx/) server and publishes every change, in
commit order, to NATS, MQTT, Kafka or an HTTP endpoint. Events follow the
`EventPayload` of the IDTA AAS specification.

## Why the database log

AAS servers that emit events themselves do so from the request path: after a
write, the server publishes what it believes it wrote. Under concurrent writes or
with several server replicas, the published order can differ from the order in
which the database committed the changes, and an event can be lost when the
process stops between commit and publish. The database log has neither problem:
it holds every committed change exactly once, in commit order. Reading it needs
no change to the AAS server's code.

## Three binaries

| Binary | Direction | What it does |
|---|---|---|
| `cmd/adapter` | out | Passthrough mirror: publishes every change of one AAS entity (shells, submodels or concept descriptions). |
| `cmd/bridge` | out | Model-driven routing: publishes only what a `BasicEventElement` in the AAS model subscribes to, on the `messageTopic` it declares. See [docs/bridge.md](docs/bridge.md). |
| `cmd/importer` | in | Consumes the adapter's events and applies them to a second AAS environment through its REST API. See [docs/importer.md](docs/importer.md). |

All three share the sources, sinks, checkpoints and event model, and are built
from the same `Dockerfile` (build argument `BINARY`).

```
 BaSyx Java V2 ── MongoDB ────┐                        ┌─→ NATS ──┐
                              ├─→ adapter / bridge ────┼─→ Kafka ─┴─→ importer ──→ AAS REST API
 BaSyx Go ─────── PostgreSQL ─┘                        ├─→ MQTT
                                                       └─→ HTTP
```

## Supported backends and sinks

| Source | Mechanism | AAS server |
|---|---|---|
| MongoDB 6.0+ | change streams with pre-images | BaSyx Java V2, BaSyx Go with MongoDB |
| PostgreSQL | logical replication (`pgoutput`) into a replica database | BaSyx Go 1.1.6 (one version per adapter build, see [docs/postgresql.md](docs/postgresql.md)) |

| Sink | Notes |
|---|---|
| NATS | JetStream; recommended |
| MQTT | QoS 0, 1 or 2 |
| Kafka | |
| HTTP | `cmd/adapter` only: POSTs every event to one endpoint, without checkpoint or delivery guarantee |

BaSyx .NET is not supported: it implements only version 1 of the AAS API and
has no MongoDB-backed persistence. BaSyx Python is not supported: its server
serves from a file backend, so there is no database change feed to observe.

## Quickstart

Requires Docker with Compose v2 and Bash (Git Bash works on Windows).

```sh
cd deploy/compose
./up.sh --source mongo --sink nats --bridge
```

This starts BaSyx Java V2 with MongoDB, NATS, three adapters (shells, submodels,
concept descriptions) and the bridge, all built from source. Edit the model in the
AAS GUI at http://localhost:18099 and watch the events in the NATS UI at
http://localhost:31311. `./down.sh` stops everything. The
[Compose README](deploy/compose/README.md) lists all combinations, for example
`--source postgresql --sink kafka` for BaSyx Go.

## Configuration

Each binary is configured through environment variables and validates them at
startup. A minimal adapter:

```sh
export SOURCE_TYPE=mongodb
export SOURCE_ENTITY=submodel
export SOURCE_URI="mongodb://user:pass@localhost:27017/aas-env?authSource=admin"
export SINK_TYPE=nats
export SINK_URL="nats://localhost:4222"
go run ./cmd/adapter
```

All variables are listed in [docs/configuration.md](docs/configuration.md).

## Events

An update of a submodel element collection, delivered by the bridge for a
`BasicEventElement` `OnChange` (shortened):

```json
{
  "source": { "type": "ModelReference", "keys": [
    { "type": "Submodel", "value": "urn:ex:sm:swn" },
    { "type": "BasicEventElement", "value": "OnChange" } ] },
  "changeType": "https://fai2.cos.dfki.de/aas/ChangeType/Updated",
  "observableReference": { "type": "ModelReference", "keys": [
    { "type": "Submodel", "value": "urn:ex:sm:swn" },
    { "type": "SubmodelElementCollection", "value": "SoftwareNameplateInstance" } ] },
  "topic": "swn",
  "commitId": "1786386845_3",
  "timestamp": "2026-08-10T18:34:15.533Z",
  "payload": { "idShort": "SoftwareNameplateInstance", "modelType": "SubmodelElementCollection", "value": [ ... ] }
}
```

The fields, payload encodings and delivery guarantees are described in
[docs/events.md](docs/events.md).

## Documentation

- [Configuration](docs/configuration.md): environment variables, database prerequisites, readiness
- [Events](docs/events.md): event format, payload encodings, ordering and delivery guarantees
- [Bridge](docs/bridge.md): sink map, event perspectives, emission order, commit barrier
- [Importer](docs/importer.md): mirroring events into a second AAS environment
- [Deployment](docs/deployment.md): container images, Docker Compose, Helm, checkpoints, message size
- [PostgreSQL](docs/postgresql.md): replica database, supported BaSyx Go version, upgrades

## Evaluation

[`evaluation/`](evaluation/README.md) holds the evaluation of the adapter: a
cross-backend integration matrix, the comparison of event order and fidelity
against BaSyx's own eventing, write-path latency and payload-encoding
benchmarks, with the recorded results and the instructions to rerun them. It is
a separate Go module and drives the adapter only as a black box.

## Building and testing

Requires Go (version in `go.mod`).

```sh
go build ./...
go test ./...                                   # unit tests, no Docker
go test -tags=integration ./...                 # integration tests, needs Docker
(cd evaluation && go test ./...)                # the evaluation module
./scripts/race.sh                               # race detector inside a Go container
```

Integration tests start MongoDB, PostgreSQL, BaSyx and the brokers with
[Testcontainers](https://golang.testcontainers.org/). If the Testcontainers
reaper fails to start (seen on Rancher Desktop and WSL), set
`TESTCONTAINERS_RYUK_DISABLED=true`; the tests remove their own containers.

## Contributing

Issues and pull requests are welcome. This repository is published from the
maintainers' internal repository; accepted pull requests are applied there and
appear here with the next publication.

## License

Apache License 2.0, Copyright DFKI GmbH. `third_party/basyx-go-components` is a
modified copy of [Eclipse BaSyx Go Components](https://github.com/eclipse-basyx/basyx-go-components)
under the MIT License.
