# Importer (IN-mirror)

`cmd/importer` consumes the change events that an adapter published to a broker
and applies them to a **target** AAS environment through its REST API. Together
with an adapter on the source side, it mirrors one AAS environment into another.

- **Idempotent apply.** Events may arrive more than once (at-least-once
  delivery); applying one again leaves the target unchanged.
- **Echo-loop suppression.** When two environments mirror each other (an adapter
  and an importer on each side), a write the importer applies would be observed
  and published again. The importer skips writes that would not change the
  target, which ends the loop.
- **Stateless.** The consumer offset is checkpointed in the source broker.

## Requirements on the adapter

- `PAYLOAD_ENCODING=json` (the default): the importer sends the payload object
  back as the REST request body.
- The same change-type vocabulary: if the adapter overrides
  `AAS_EVENT_SEMID_CREATED`, `…_UPDATED` or `…_DELETED`, set the same values on
  the importer. Events with an unknown `changeType` are skipped.

## Configuration

The configuration mirrors the adapter's with the roles reversed:

| Variable           | Required | Default         | Description |
|--------------------|----------|-----------------|-------------|
| `SOURCE_TYPE`      | yes      | —               | Broker to consume from: `kafka` or `nats`. |
| `SOURCE_URL`       | yes      | —               | Broker connection URL (e.g. `nats://host:4222`, `host:9092`). |
| `SOURCE_TOPIC`     | yes      | —               | Topic/subject to consume: the adapter's `SINK_TOPIC`. |
| `TARGET_URL`       | yes      | —               | Root of the target AAS environment API (serves `/shells`, `/submodels`, `/concept-descriptions`). |
| `CHECKPOINT_TYPE`  | no       | = `SOURCE_TYPE` | Checkpoint store backend. Must match `SOURCE_TYPE`: the store lives in the source broker. |
| `CHECKPOINT_TOPIC` | no       | store default   | Subject/topic/stream the consumer offset is stored in. |
| `LOG_LEVEL`        | no       | `info`          | Log verbosity: `debug`, `info`, `warn` or `error`. |

Optional tuning of the REST client:

| Variable | Default | Description |
|---|---|---|
| `APPLY_BASYX_TIMEOUT` | `10s` | Timeout of one request, a Go duration. |
| `APPLY_BASYX_MAX_ATTEMPTS` | `4` | Attempts per request, retries included. |
| `APPLY_BASYX_SUPPRESS_NOOP` | `true` | Skip writes that would not change the target (the echo-loop suppression). `false` disables it. |

## Checkpoint key

The checkpoint key is derived from the source and `TARGET_URL` together (a hash
of the URL, so the key is not human-readable). Two importers that consume the
same `SOURCE_TOPIC` into different targets, for example a staging and a
disaster-recovery environment, never share a consumer offset, even with the
default `CHECKPOINT_TOPIC`.
