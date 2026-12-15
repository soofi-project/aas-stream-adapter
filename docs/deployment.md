# Deployment

Each binary runs as a single container. A Docker Compose stack for local use and
a Helm chart for Kubernetes are included.

## Container images

Prebuilt images for linux/amd64 and linux/arm64 are published on the GitHub
Container Registry:

| Binary | Image |
|---|---|
| adapter | `ghcr.io/soofi-project/aas-stream-adapter` |
| bridge | `ghcr.io/soofi-project/aas-stream-bridge` |
| importer | `ghcr.io/soofi-project/aas-stream-importer` |

A release `vX.Y.Z` is tagged `X.Y.Z`, `X.Y` and `latest`; the `main` tag
follows the main branch, and every image is also tagged `sha-<commit>`. Release
tags and `main` are kept for good; other `sha-<commit>` images are pruned beyond
the ten newest, so pin a release rather than a commit. The Helm chart uses the adapter image at the
chart's `appVersion` unless `image.tag` is set.

Each image contains the license texts and notices of everything linked into the
binary under `/licenses`: this project's `LICENSE` and `NOTICE` at the top,
the Go standard library and the third-party modules under
`/licenses/third_party/go/`. The Eclipse Paho MQTT
clients are dual-licensed EPL-2.0 / EDL-1.0 and are distributed under the
Eclipse Distribution License 1.0.

To build an image yourself, use the one `Dockerfile`; the `BINARY` build
argument selects the entry point:

```sh
docker build -t aas-stream-adapter .                         # cmd/adapter (default)
docker build -t aas-stream-bridge --build-arg BINARY=bridge .
docker build -t aas-stream-importer --build-arg BINARY=importer .
```

The image is a static binary on Alpine, runs as a non-root user and has a
writable `/data` directory for the bridge's index checkpoint
(`INDEX_CHECKPOINT_PATH=/data/route-index-checkpoint`); mount a volume there to
keep it across restarts.

## Docker Compose

[`deploy/compose`](../deploy/compose/README.md) brings up a complete
environment: a BaSyx runtime with its database, a broker, the adapters and
optionally the bridge, plus web UIs to edit the AAS model and watch the events.

```sh
cd deploy/compose
./up.sh --source mongo --sink nats            # BaSyx Java V2 + MongoDB → NATS
./up.sh --source postgresql --sink kafka      # BaSyx Go + PostgreSQL → Kafka
./up.sh --source mongo --sink nats --bridge   # plus the bridge
./down.sh
```

The passwords in `deploy/compose/.env` are development defaults; do not reuse
them anywhere else.

## Kubernetes (Helm)

```sh
helm upgrade --install adapter deploy/chart \
  -f deploy/chart/values-mongo.yaml \
  -f deploy/chart/values-nats.yaml \
  --set config.source.uri="mongodb://db:27017" \
  --set config.sink.url="nats://broker:4222"
```

One release runs one adapter for one AAS entity. By default the chart expects
the broker to be managed externally and reachable at `config.sink.url`. For
development, Kafka and NATS can instead run in-cluster through the bundled
[Strimzi Kafka Operator](https://strimzi.io/charts) and
[NATS](https://nats-io.github.io/k8s/helm/charts) subcharts: enable them with
`--set kafka.enabled=true` or `--set nats.enabled=true`. MQTT has no bundled
subchart and is always an external broker. See the
[chart README](../deploy/chart/README.md) for the values files.

## Checkpoints

The adapter stores its position in the source's log as a checkpoint in the
broker (`CHECKPOINT_TYPE`, by default the sink's broker), so the container keeps
no state of its own. Two deployments sharing a broker need distinct
`CHECKPOINT_TOPIC`s.

With MQTT the checkpoint is a retained message, so run the broker with
persistence (Mosquitto: `persistence true`). A broker that loses its retained
messages on a restart makes the adapter take its next start for a first start:
it starts live and skips every change since its last checkpoint. Loading also
relies on the broker sending a retained message as part of a subscription,
before any later publish on the topic, which Mosquitto does. The adapter needs
read and write access to the checkpoint topics.

## Message size

One event is one broker message, and a create or update event of a submodel
carries the whole submodel. The broker's message limit is therefore the limit
for the largest submodel: about 3.3 MB per 40,000 simple properties; roughly
12,000 properties already exceed 1 MB. Both sides of the connection have a
limit, and both must allow the event:

| Broker | Broker default | Producer side | Compose stack |
|---|---|---|---|
| NATS | `max_payload` 1 MB (config file only, no CLI flag) | follows the server's `max_payload`, read on connect | `nats.conf`: `max_payload: 8MB` (the recommended ceiling) |
| Kafka | `message.max.bytes` about 1 MB | `SINK_KAFKA_MAX_MESSAGE_BYTES`, default 10 MiB (kafka-go itself would stop at 1 MiB) | broker 10 MiB (`KAFKA_MESSAGE_MAX_BYTES`) |
| MQTT | broker specific | none | Mosquitto `message_size_limit` (default 0 = protocol maximum); not checked by the adapter |

The effective limit is logged at startup (`server message size limit` for NATS,
`producer message size limit` for Kafka).

The adapter deliberately **halts** on an event above the limit instead of
skipping it: dropping a create or update would leave every later element event
or delete for that entity applied to a mirror that never saw its base state. The
log shows one `ERROR` line naming the entity, change type, commit id, size,
limit and the setting to raise; the process exits and the checkpoint stays
behind the change. Only the affected adapter process stops (one per source
entity).

To resume, raise the limit on the broker **and** on the producer (NATS
`max_payload`; Kafka `message.max.bytes` plus `SINK_KAFKA_MAX_MESSAGE_BYTES`,
and for a topic that already exists its `max.message.bytes`), then restart the
adapter. It resumes from the stored checkpoint and the stuck change goes
through.

For the HTTP sink, an HTTP 413 from the subscriber is reported with the same
error type; that sink only logs and drops the event (it has no checkpoint).
Consumer-side limits (e.g. Kafka consumer fetch sizes) are separate and not
covered here.

The bundled in-cluster NATS subchart (`nats.enabled=true`) runs with the server
default `max_payload` of 1 MB; raise it through the subchart's `config` values
if submodels can exceed that.
