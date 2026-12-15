# Matrix over every transport — addendum to campaign eval-2026-12-15

The campaign `eval-2026-12-15` (`401bae7`) and its MQTT addendum (`eval-2026-12-15-bridge-mqtt`)
covered the matrix only in part:

- the passthrough adapter ran S1–S9 over Kafka only, with an S1 smoke over NATS, MQTT and HTTP on MongoDB,
- the bridge ran over NATS and MQTT, but not over Kafka,
- the observable perspective ran on PostgreSQL only.

This addendum adds the missing cells.
It changes only `evaluation/matrix/*_test.go` and the runbook.
`git diff --stat 401bae7..609cccf -- cmd internal` is empty, so the adapter and the bridge are the build of the campaign.

- **Tag:** `eval-2026-12-15-matrix-transports` = `609cccf`. `eval-2026-12-15` is not moved.
- **Run:** 2026-12-11 21:40–22:04 UTC, from a worktree detached at the tag.
  Environment as in the campaign: `DOCKER_HOST=npipe:////./pipe/docker_engine`,
  `TESTCONTAINERS_RYUK_DISABLED=true`, `GOFLAGS=-count=1`.
  Host quiet before the run (only buildkit, 0.02 % CPU, see `head.txt`).
  The run checks correctness only; no timing in it is a result.
- **Command per test:** `go test ./matrix/ -tags=integration -run '^<T>$' -v -p 1 -timeout 30m`
  (from `evaluation/`), one test after another.
- **Scope of the run:** every matrix cell at one tag, old and new, so the claim rests on one run.
  It adds the PostgreSQL smoke and PUT tests, because their start helper was refactored.

## What the new cells assert

- **Passthrough adapter.** The S1–S9 runner now reads through a small feed per transport.
  Each backend keeps one expectation table, shared by every transport: the event is derived before the sink,
  so a transport may change how an event travels but never which event it is.
  NATS, MQTT and HTTP carry no key, so the key is derived from the payload's `observableReference`.
  The Kafka cells check that this derivation equals the record key, which is what lets the other transports reuse the assertions.
- **HTTP** runs the eventing pipeline (`internal/eventing`, no checkpoint), not the mirror pipeline of the broker sinks.
  Its two cells are the first matrix evidence for that path.
  They also fail if the runner dropped an event after a failed POST, since a drop would let S7 pass for the wrong reason.
- **Bridge over Kafka.** Every registration routes to its own topic, created by the bridge.
  The feed counts consumed records over all partitions of a topic.
- **Observable perspective on MongoDB.** The same subset (S1, S2, S6, one event per BEE and destination) and the same expectations as on PostgreSQL.
  MongoDB diffs at top-level idShort, so a change inside the container arrives at the container,
  as PostgreSQL's collapse onto `root_sme_id` makes it arrive there.

Two assertions of the existing Kafka cells changed:

- they now also check the record key against the `observableReference`,
- S8's mutation event is picked by its change type instead of by position.

## Results

| Test | Publisher | Backend | Transport | Result |
|---|---|---|---|---|
| `TestAdapterMongoMatrix` | passthrough | MongoDB | Kafka | PASS, S1–S9 |
| `TestAdapterMongoMatrixNATS` | passthrough | MongoDB | NATS | PASS, S1–S9 (new) |
| `TestAdapterMongoMatrixMQTT` | passthrough | MongoDB | MQTT | PASS, S1–S9 (new) |
| `TestAdapterMongoMatrixHTTP` | passthrough | MongoDB | HTTP | PASS, S1–S9 (new) |
| `TestAdapterPostgresMatrix` | passthrough | PostgreSQL | Kafka | PASS, S1–S9 |
| `TestAdapterPostgresMatrixNATS` | passthrough | PostgreSQL | NATS | PASS, S1–S9 (new) |
| `TestAdapterPostgresMatrixMQTT` | passthrough | PostgreSQL | MQTT | PASS, S1–S9 (new) |
| `TestAdapterPostgresMatrixHTTP` | passthrough | PostgreSQL | HTTP | PASS, S1–S9 (new) |
| `TestBridgeMongoMatrix` | bridge | MongoDB | NATS | PASS, S1–S9 |
| `TestBridgeMongoMatrixMQTT` | bridge | MongoDB | MQTT | PASS, S1–S9 |
| `TestBridgeMongoMatrixKafka` | bridge | MongoDB | Kafka | PASS, S1–S9 (new) |
| `TestBridgePostgresMatrix` | bridge | PostgreSQL | NATS | PASS, S1–S9 |
| `TestBridgePostgresMatrixMQTT` | bridge | PostgreSQL | MQTT | PASS, S1–S9 |
| `TestBridgePostgresMatrixKafka` | bridge | PostgreSQL | Kafka | PASS, S1–S9 (new) |
| `TestBridgeMongoObservable` | bridge, observable | MongoDB | NATS | PASS, 4/4 (new) |
| `TestBridgePostgresObservable` | bridge, observable | PostgreSQL | NATS | PASS, 4/4 |
| `TestSinkSmokes` | passthrough | MongoDB | NATS, MQTT, HTTP | PASS, 3/3 |
| `TestAdapterPostgres{AASSmoke,ConceptDescriptionSmoke,AASPut,ConceptDescriptionPut,SubmodelLifecycle,PutWhileAdapterIsDown}` | passthrough | PostgreSQL | Kafka | PASS (regression) |

No subtest was skipped, and no container was left behind after any test.
The bridge does not support HTTP by design (`cmd/bridge/wiring.go`), so every publisher now runs S1–S9 over every transport it supports, on both backends.
The bridge's routing table is the same on both backends and over every transport.

Raw logs, the run header (`head.txt`) and the per-test summary are in `matrix-transports-results/`.

The table records the run at `eval-2026-12-15-matrix-transports` on BaSyx Java 2.0.0-milestone-10 and stays as it is.
Its MongoDB rows were rerun on BaSyx Java 2.0.0-milestone-17 in campaign `eval-2026-12-m17` (`8b77ce4`, 2026-12-12, group B2-mongo):
`TestAdapterMongoMatrix`, `-NATS`, `-MQTT`, `-HTTP`, `TestBridgeMongoMatrix`, `-Kafka`, `-MQTT`, `TestBridgeMongoObservable` and `TestSinkSmokes` pass with the same subtests, and no subtest was skipped.
The PostgreSQL rows were not rerun, since BaSyx Go is unchanged.
Logs in `<workdir>/campaign-eval-2026-12-m17/B2-matrix-*/run.log`, manifest in `campaign-runbook.md`.

Paper: covers §06 "All scenarios pass … over Kafka, NATS, MQTT, and HTTP … over Kafka, NATS, and MQTT" and the observable perspective on both backends
(walkthrough item EA-R1 in the paper repo).
