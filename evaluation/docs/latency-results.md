# Commit-to-broker event latency

**Generated — do not hand-edit.** Rendered by `ordering.RenderLatencyReport` via `TestRenderLatencyReport`.

## What is measured

The write-path evaluation measures what the adapter *costs BaSyx*. This measures what the adapter itself *takes*: the interval between a commit landing in the database log and the corresponding event reaching the broker. Taking publication off the request path is only worth having if what replaces it arrives in time, and that is the question the defect counters do not answer.

Concretely: **broker arrival minus arrival at a minimal independent reader of the database log**, both stamped with `time.Now()` in the harness process. Both readers live in that one process, so the difference is free of clock skew by construction. The database's own commit timestamp is *not* subtracted from a broker-side one: those are two foreign clocks and nothing reconciles them.

### Three limits, stated up front

1. **It under-reports.** The ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. `Reader lag` bounds it — the gap between host receipt and the database's own commit instant — but that gap also contains the host-to-database clock offset and cannot be separated from it, so it is a bound and not a correction.
2. **Negative samples are real, not noise.** BaSyx' repository features publish inside the request, so an event can reach the broker before the commit is readable from the log at all. Samples are kept signed; clamping at zero would erase exactly the in-request publisher's head start, which is a finding and not an artefact.
3. **Ack semantics differ by transport.** MQTT runs are pinned to QoS 0 to match what BaSyx Java publishes at, and QoS 0 returns on handoff rather than on ack. A Kafka figure and an MQTT figure are therefore not the same quantity, and the comparison to draw is between arms within a transport, never across transports.

### Which cell compares the arms

**N=1 is the comparison.** There both arms deliver every committed value, so the two percentile columns describe the same population and the difference between them is the mechanism — what it costs to publish from the log rather than from inside the request.

**At N=10 only the adapter's figure is interpretable.** The in-request arm loses most of its events there, so its distribution is over survivors — and the survivors are not a random sample. A re-read publisher publishes whatever the read returned, which is the value of whichever write committed last before that read; the events that survive are therefore systematically the ones whose commit was most recent, i.e. the fast ones. Its N=10 latency is biased low by an amount the data cannot recover. Read that row as *behaviour under load for the arm that delivered everything*, not as a comparison.

### What is not measured

The adapter's internal spans — log read, event built, publish acked — are not decomposed. The adapter carries no metrics, tracing or timing facility, so there is no in-flight timestamp to read. The figure here is end to end.

## Run constants

| Constant | Value |
|---|---|
| Dataset | synthetic, 40000 shells / 240000 submodels (seed-snapshot 'synthetic'), probe element OrderingProbe (xs:long) on urn:synthetic:writepath:submodel:000009:00 |
| Submodel size | ~8.8 kB p50 (generator default; the size axis is tracked separately) |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java | 2.0.0-milestone-10 |
| BaSyx Go | 1.0.0-rc.6 |
| Adapter commit | MongoDB arms b2e2f69; PostgreSQL arm 439ae9f (numeric lexical form + WAL value overlay; both PostgreSQL-only) |

## mongo-kafka-c2a (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 2.3 ms (2.0–3.3) | 3.7 ms (3.4–5.5) | 4.9 ms (4.4–8.1) | 4 | 0 | 4.4 ms (3.8–5.2) |
| 1 | basyx | 5 | 2500 | 2.1 ms (1.4–2.7) | 3.4 ms (2.5–4.0) | 5.1 ms (3.2–6.5) | 5 | 0 | 4.4 ms (3.8–5.2) |
| 10 | adapter | 5 | 113 | 9.7 ms (3.8–38.9) | 204.0 ms (26.7–305.8) | 204.0 ms (29.4–305.8) | 2 | 2387 | 12.9 ms (9.2–14.6) |
| 10 | basyx | 5 | 724 | -7.9 ms (-9.6–-4.8) | -2.2 ms (-2.5–15.3) | 6.8 ms (1.1–31.2) | 676 | 1776 | 12.9 ms (9.2–14.6) |

## mongo-kafka-c2b (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.7 ms (1.5–2.1) | 2.9 ms (2.6–3.5) | 4.1 ms (3.7–5.0) | 1 | 0 | 4.0 ms (3.8–4.7) |
| 1 | basyx | 5 | 2500 | 1.3 ms (1.0–2.1) | 2.3 ms (1.7–4.0) | 3.7 ms (2.8–5.5) | 3 | 0 | 4.0 ms (3.8–4.7) |
| 10 | adapter | 5 | 2500 | 103.7 ms (35.9–178.6) | 131.5 ms (93.1–242.8) | 133.7 ms (102.3–260.3) | 0 | 0 | 9.6 ms (9.3–11.9) |
| 10 | basyx | 5 | 682 | -5.9 ms (-8.0–-4.7) | 0.0 ms (-3.2–29.2) | 28.8 ms (-2.1–36.7) | 651 | 1818 | 9.6 ms (9.3–11.9) |

## postgres-kafka (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.3–1.9) | 3.5 ms (2.9–4.0) | 4.7 ms (4.5–5.5) | 4 | 0 | 1.7 ms (1.7–1.8) |
| 10 | adapter | 5 | 2500 | 1.7 ms (1.5–1.8) | 3.8 ms (2.4–6.6) | 6.1 ms (2.8–50.1) | 2 | 0 | 1.7 ms (1.5–1.7) |

## Notes

500 ops per cell, 100-op sanity gate, 15 s settle, concurrency 1 and 10, REPEATS=5 via evaluation/compose/run-ordering.sh. The probe is a single element of a single submodel, so every event passes through one serial pipeline — the N=10 figures are a single-shard drain, not a per-event cost.
