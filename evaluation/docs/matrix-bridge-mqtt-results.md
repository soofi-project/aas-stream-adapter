# Bridge matrix over MQTT — addendum to campaign eval-2026-12-15 (#309)

The campaign `eval-2026-12-15` (`401bae7`) ran the bridge's S1–S9 matrix over NATS only.
The MQTT cells (`TestBridgeMongoMatrixMQTT`, `TestBridgePostgresMatrixMQTT`) came with #307,
merged as `c84d293`, which changes only `evaluation/matrix/*_test.go`. The adapter code is
therefore the same as at `401bae7`.

- **Tag:** `eval-2026-12-15-bridge-mqtt` = `c84d293`. `eval-2026-12-15` is not moved.
- **Run:** 2026-12-09 14:02–14:05, from a worktree detached at the tag, not through
  `campaign-queue.sh` (it pins `401bae7`). Same environment as the campaign:
  `DOCKER_HOST=npipe:////./pipe/docker_engine`, `TESTCONTAINERS_RYUK_DISABLED=true`,
  `GOFLAGS=-count=1`. Host quiet before the run (only buildkit, 0.00 % CPU).
- **Command per test:** `go test ./matrix/ -tags=integration -run '^<T>$' -v -timeout 0`
  (from `evaluation/`).

| Test | Result | Subtests |
|---|---|---|
| `TestBridgeMongoMatrixMQTT` | PASS (119 s) | S1–S9 PASS |
| `TestBridgePostgresMatrixMQTT` | PASS (65 s) | S1–S9 PASS |

Raw logs and the run header are in `matrix-bridge-mqtt-results/`.

`TestBridgeMongoMatrixMQTT` was rerun on BaSyx Java 2.0.0-milestone-17 in campaign `eval-2026-12-m17`
(`8b77ce4`, 2026-12-12, block B2-matrix-BridgeMongoMQTT), S1–S9 PASS. The table above stays the milestone-10 run.

Paper: covers §06 "All nine scenarios pass … the bridge over NATS and MQTT, on MongoDB and
PostgreSQL" (walkthrough item D3-E1 in the paper repo).
