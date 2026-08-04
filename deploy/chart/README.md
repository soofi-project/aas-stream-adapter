# aas-stream-adapter Helm Chart

Deploys `aas-stream-adapter` / `aas-stream-bridge` into Kubernetes.

> **Status:** structure only. `Chart.yaml` and `values.yaml` are in place, but
> `templates/` is still empty — the Deployment/ConfigMap templates that
> actually render a workload land in #30, Secret handling and `NOTES.txt` in
> #31. Until then `helm install`/`helm template` render nothing beyond the
> optional subcharts below.

## Prerequisites

- Helm 3
- A reachable AAS backend (MongoDB or PostgreSQL) — not part of this chart
- A reachable message broker (NATS, MQTT, or Kafka), unless you enable one of
  the bundled quick-start subcharts below

## Quick Start

```sh
# fetch the Strimzi/NATS subchart dependencies (only needed once, or after
# bumping their versions in Chart.yaml)
helm dependency update deploy/chart

# render/verify without installing
helm lint deploy/chart
helm template deploy/chart -f values.yaml

# install
helm install aas-stream-adapter deploy/chart -f values.yaml
```

## Configuration

`values.yaml`'s `config:` block mirrors the adapter's actual environment-variable
surface (`internal/config/config.go`) 1:1 — see the comments in
[`values.yaml`](values.yaml) for the full list (`SOURCE_*`, `SINK_*`,
`CHECKPOINT_*`, `PAYLOAD_ENCODING`, `EVENT_PERSPECTIVE`, `LOG_LEVEL`). Once #30
lands, these values populate the Deployment's env vars / a ConfigMap.

`config.source.uri` is sensitive (a database connection string) and will move
into a Kubernetes Secret in #31 — until then, avoid committing real credentials
into a values file that gets checked in.

## Optional in-cluster brokers (quick-start / dev)

By default `kafka.enabled` and `nats.enabled` are both `false`: the chart
expects `config.sink.url` to point at an externally managed broker. For
quick-start or dev use, Kafka and/or NATS can be deployed in-cluster instead,
via the bundled official subcharts:

```sh
# in-cluster Kafka via the Strimzi Kafka Operator
helm install aas-stream-adapter deploy/chart -f values.yaml --set kafka.enabled=true

# in-cluster NATS via the official NATS chart
helm install aas-stream-adapter deploy/chart -f values.yaml --set nats.enabled=true
```

Note that `kafka.enabled=true` only deploys the **Strimzi operator** — it does
not by itself create a `Kafka` custom resource (cluster). Provisioning an
actual Kafka cluster once the operator is running is out of scope for this
chart.

**MQTT has no bundled subchart.** There is no canonical, actively maintained
community Helm chart for an MQTT broker (Eclipse Mosquitto or otherwise), so
the `mqtt` sink always requires an externally managed broker — point
`config.sink.url` at it.

## Dependencies

| Chart                     | Repository                                       | Version | Condition       |
|----------------------------|--------------------------------------------------|---------|------------------|
| `strimzi-kafka-operator`   | https://strimzi.io/charts                        | 1.1.0   | `kafka.enabled`  |
| `nats`                     | https://nats-io.github.io/k8s/helm/charts        | 2.14.2  | `nats.enabled`   |
