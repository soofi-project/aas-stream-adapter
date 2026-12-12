# Delivery over NATS and MQTT, and under broker outage and crash — addendum to campaign eval-2026-12-m17 (#315)

This addendum adds two load arms on transport–backend combinations the campaign's ordering runs did not cover
(NATS on MongoDB, MQTT on PostgreSQL), and a fault test. It is not part of the tagged campaign.

- **Commit:** `9a5ba3a` (branch `feature/315-nats-mqtt-load-and-outage`), one commit on top of the campaign tag
  `eval-2026-12-m17` (`8b77ce4`). It changes files under `evaluation/` only, so the adapter code is the tagged one.
- **Systems:** BaSyx Java `2.0.0-milestone-17` on MongoDB, BaSyx Go 1.1.6 on PostgreSQL.
- **Run:** 2026-12-12, from a checkout at `9a5ba3a`, on the campaign's host. The load arms ran the adapter image
  `aas-stream-adapter:9a5ba3a`, and the outage test builds the adapter binary from the checkout (`go build ./cmd/adapter`).
  Environment: `DOCKER_HOST=npipe:////./pipe/docker_engine`, `TESTCONTAINERS_RYUK_DISABLED=true`.

## Load over NATS (MongoDB) and MQTT (PostgreSQL)

`run-ordering.sh` arms `mongo-nats-c2b` and `postgres-mqtt` with `REPEATS=3` and
`ORDERING_CONCURRENCY=1,2,5,10,20,50`, 500 ops per cell, probe element `OrderingProbe` on
`urn:synthetic:writepath:submodel:000009:00`. Snapshots: `eval-snapshots-m17` (MongoDB), `eval-snapshots` (PostgreSQL).
One arm per run: BaSyx Java ships no NATS publisher, and BaSyx Go ships no in-request publisher. MQTT runs at QoS 1.

| Arm | Cells | Lost | Inversions | Stale | Misaddressed | Unexpected | Sanity gate |
|---|---|---|---|---|---|---|---|
| `mongo-nats-c2b` | 18 (6 × 3 repeats on one stack start) | 0 | 0 | 0 | 0 | 0 | passed ×3 |
| `postgres-mqtt` | 18 (6 × 3 stack starts) | 0 | 0 | 0 | 0 | 0 | passed ×3 |

Reports, result JSONs and logs: `delivery-transports-outage-results/ordering-*/`. The rendered reports carry
two-arm wording (the intro and "both arms" in the sanity-gate line) although these runs have one arm. The log line
(`[adapter] clean at concurrency 1`) is the exact one. `ordering-postgres-mqtt/head.txt` shows containers of the
previous NATS arm still up and idle (≤ 2.1 % CPU) when the PostgreSQL arm's header was captured. That they were
removed before its measurement is not recorded.

## Broker outage and adapter crash (MongoDB, Kafka)

`OUTAGE_REPORT_OUT=<file> go test ./matrix/ -tags=integration -run '^TestAdapterMongoBrokerOutageAndCrash$' -v -timeout 0` (from
`evaluation/`), 5 runs. 300 sequential value PATCHes on one element. Kafka is paused after write 60 for 45 s in all,
which exceeds the adapter's 30 s publish timeout. Writes 61–140 run during the pause. The adapter is hard-killed
after write 200, writes 201–260 run while it is down, and it is restarted after write 260. The harness waits for
values 1060, 1140, 1200 and 1260 on the topic before the next phase, and for 1300 before scoring.

| Run | Committed | Delivered | Distinct | Duplicates | Lost | First arrivals out of order | Adapter exited (outage phase) | Unplanned exits |
|---|---|---|---|---|---|---|---|---|
| r1–r5 (each) | 300 | 302 | 300 | 2 | 0 | 0 | yes | 1 |

In every run the adapter exited once, 0.35–0.37 s after the unpause (45.4 s after the pause), with
`kafka: publish to topic "matrix-outage-events": context deadline exceeded`. The adapter thus logged the error and
exited only once the broker was back. The harness keeps only the last error line, so whether anything was logged
when the 30 s timeout elapsed is not recorded. The harness comment expects the process to exit once kafka-go's
in-flight batch gives up or succeeds. That was not traced further. The harness restarted the adapter
against the same checkpoint, and it resumed without loss. The hard kill lost nothing either. Delivery is
at-least-once, so the duplicates are reported, not failed.

Reports and logs: `delivery-transports-outage-results/adapter-outage-*`.
