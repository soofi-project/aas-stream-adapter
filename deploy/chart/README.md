# aas-stream-adapter Helm Chart

Deploys `aas-stream-adapter` / `aas-stream-bridge` into Kubernetes.

## Prerequisites

- Helm 3 or 4
- A reachable AAS backend (MongoDB or PostgreSQL) — not part of this chart
- A reachable message broker (NATS, MQTT, or Kafka), unless you enable one of
  the bundled quick-start subcharts below

## Quick Start

```sh
# fetch all dependencies (PostgreSQL, NATS, Strimzi, dev tools)
helm dependency update deploy/chart

# create your local config (sensitive values, not committed)
cp deploy/chart/.env deploy/chart/.env.local
# edit .env.local with your SOURCE_URI and SINK_URL

# deploy (infra auto-deployed when env vars not set)
cd deploy/chart
./up.sh --source mongo --sink nats

# deploy with dev tools (Kafka UI, NUI)
./up.sh --source mongo --sink nats --dev

# deploy PostgreSQL + Kafka + Kafka UI (full test stack)
./up.sh --source postgres --sink kafka --dev

# deploy with external DB/broker (production)
SOURCE_URI=... SINK_URL=... ./up.sh --source mongo --sink nats

# check status
kubectl get pods -n default -l app.kubernetes.io/instance=aas-stream-adapter

# teardown
./down.sh
```

## Configuration Files

Values are split into composable files — combine one source + one sink:

| File | Purpose |
|------|---------|
| `values.yaml` | Base defaults (image, probes, resources) |
| `values-mongo.yaml` | Source: MongoDB + BaSyx Java V2 |
| `values-postgres.yaml` | Source: PostgreSQL + BaSyx Go |
| `values-nats.yaml` | Sink: NATS |
| `values-kafka.yaml` | Sink: Kafka (Strimzi) |
| `values-mqtt.yaml` | Sink: MQTT |
| `values-http.yaml` | Sink: HTTP REST (eventing) |
| `values-postgres-db.yaml` | Infra: PostgreSQL database (Bitnami) |
| `values-nats-broker.yaml` | Infra: NATS broker |
| `values-kafka-broker.yaml` | Infra: Kafka broker (Strimzi) |
| `values-dev.yaml` | Dev tools: Kafka UI, NUI |

The `up.sh` script combines these automatically:

```sh
# External DB/broker (production)
./up.sh --source mongo --sink nats

# In-cluster infra (auto-deployed when env vars not set)
./up.sh --source postgres --sink nats

# Full test stack (infra + dev tools)
./up.sh --source postgres --sink kafka --dev

# dry-run (render only)
./up.sh --source mongo --sink nats --dry-run
```

Or combine manually:

```sh
helm upgrade --install adapter deploy/chart \
  -f deploy/chart/values-mongo.yaml \
  -f deploy/chart/values-nats.yaml \
  -f deploy/chart/values-postgres-db.yaml \
  -f deploy/chart/values-nats-broker.yaml \
  --set config.source.uri="mongodb://db:27017" \
  --set config.sink.url="nats://broker:4222"
```

## Secrets

Sensitive values (`SOURCE_URI`, `SINK_URL`) are stored in a Kubernetes Secret.
You have two options:

### Option 1: Managed Secret (default)

Set `config.source.uri` and `config.sink.url` via `--set`. The chart creates
a Secret with base64-encoded values.

### Option 2: Existing Secret

Reference a pre-existing Secret via `secret.existingSecret`:

```yaml
secret:
  existingSecret: "my-adapter-secrets"
```

The Secret must contain keys `SOURCE_URI` and `SINK_URL` (or override the
key names via `secret.sourceUriKey` / `secret.sinkUrlKey`).

## Environment Variables

Create `.env.local` from `.env` and fill in your values:

```sh
SOURCE_URI="mongodb://user:pass@db:27017"
SINK_URL="nats://user:pass@broker:4222"
RELEASE_NAME="aas-stream-adapter"
NAMESPACE="default"
```

The `.env.local` file is git-ignored. Never commit real credentials.

## Optional in-cluster brokers (quick-start / dev)

By default `kafka.enabled` and `nats.enabled` are both `false`: the chart
expects `config.sink.url` to point at an externally managed broker. For
quick-start or dev use, Kafka and/or NATS can be deployed in-cluster instead,
via the bundled official subcharts:

```sh
# in-cluster Kafka via the Strimzi Kafka Operator
./up.sh --source mongo --sink kafka --set kafka.enabled=true

# in-cluster NATS via the official NATS chart
./up.sh --source mongo --sink nats --set nats.enabled=true
```

Note that `kafka.enabled=true` only deploys the **Strimzi operator** — it does
not by itself create a `Kafka` custom resource (cluster). Provisioning an
actual Kafka cluster once the operator is running is out of scope for this
chart.

**Strimzi is a cluster singleton.** Its `ClusterRole`/`ClusterRoleBinding`
names are fixed by the upstream chart (`strimzi-cluster-operator`, …) rather
than parameterized by release name, so only **one** `kafka.enabled=true`
install can exist per cluster — a second install (different namespace or
release name) collides with the first's cluster-scoped RBAC objects. `nats`
has no such restriction; it stays fully namespaced.

**MQTT has no bundled subchart** — there is no canonical, actively maintained
community Helm chart for a standalone MQTT broker (Eclipse Mosquitto or
otherwise) to depend on. However, if `nats.enabled=true` is already in use,
NATS itself speaks MQTT natively: its built-in MQTT gateway can be turned on
via

```sh
--set nats.enabled=true \
--set nats.config.mqtt.enabled=true \
--set nats.config.jetstream.enabled=true
```

(`jetstream.enabled=true` is **required** — NATS refuses to start in
standalone mode with `mqtt.enabled=true` and JetStream off:
`mqtt requires JetStream to be enabled if running in standalone mode`).
This exposes port `1883` mapped onto NATS subjects — a real MQTT broker
without a separate chart. Point `config.sink.url` at it
(`tcp://<release>-nats:1883`). Kafka has no MQTT equivalent: Strimzi does not
speak MQTT, and bridging it would need a separate Kafka Connect MQTT connector
this chart does not provide. Without `nats.enabled=true`, the `mqtt` sink
still requires an externally managed broker.

## Dependencies

| Chart                     | Repository                                       | Version | Condition            |
|----------------------------|--------------------------------------------------|---------|----------------------|
| `postgresql`               | https://charts.bitnami.com/bitnami               | 18.8.9  | `postgresql.enabled` |
| `nats`                     | https://nats-io.github.io/k8s/helm/charts        | 2.14.4  | `nats.enabled`       |
| `strimzi-kafka-operator`   | https://strimzi.io/charts                        | 1.1.0   | `kafka.enabled`      |
| `kafka-ui`                 | https://provectus.github.io/kafka-ui-charts      | 0.7.6   | `devTools.kafkaUi.enabled` |
| `nui`                      | https://nats-nui.github.io/k8s/helm/charts       | 0.1.6   | `devTools.nui.enabled` |
