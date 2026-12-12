# Dual-write vs. CDC: event ordering

BaSyx Java's Kafka/MQTT repository features publish inside the request path: they write the element, read it back, and publish what the read returned, with no transaction spanning the two. The adapter publishes from the database log — the MongoDB change stream, whose delivery order is the oplog order, or the PostgreSQL write-ahead log, delivered in commit order. Both run at the same time against the same load, on separate topics of the same broker, scored against the same ground truth — so run-to-run variance cannot account for a difference between them.

**PostgreSQL runs have one arm, not two.** BaSyx Go ships no in-request publisher to compare against, which is the same reason the write-path evaluation has no C1 there. Such a run measures the adapter against the ground truth alone.

Several defect classes, not one. The re-read means a value that lost the race is never published while the winner's is published twice, so the damage is loss and duplication as well as reordering — and an event can also arrive intact but at the wrong address.

| Defect | Definition |
|---|---|
| Inversion | broker order contradicts commit order, over pairs present in both |
| Lost | a committed value that no event ever carried |
| Stale | a value published more often than it was committed |
| Misaddressed | an event delivering a committed value under a different idShort path than the one that commit wrote to |
| Unexpected | an event carrying a value that was never committed — a leaking measurement, not a publisher defect |

`Misaddressed` is counted against `Checked`, and `Unverifiable` is neither. An arm whose payload format carries no address — BaSyx over MQTT publishes the bare element and puts the address in the topic — has every matched event counted as unverifiable, and its zero in the `Misaddr.` column means *not measured*, not *none found*.

Where a cell shows fewer **events** than **commits** on an MQTT run, BaSyx failed to send some publishes after their writes had committed: its MQTT client rejects a publish while its window of QoS 1 publishes in flight is full, and BaSyx only logs the failure. That is a second dual-write loss, at publish time rather than at the re-read. `Rejected` counts the failures BaSyx logged in the cell, and `Events` + `Rejected` = `Commits` when nothing else dropped a message. Each rejected publish either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the re-read loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:22:14Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0045% | 1/22366 | 288 | 288 | 0/212 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 8.2 ms | 10.9 ms | 12.9 ms | 5.6 ms | 19.9 ms | 0 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 20.1 ms | 22.6 ms | 25.2 ms | 14.1 ms | 28.6 ms | 0 | 0 | 5.8 ms |
| 1 | basyx | 500 | 7.6 ms | 8.6 ms | 10.7 ms | 5.0 ms | 14.7 ms | 0 | 0 | 5.7 ms |
| 1 | adapter | 500 | 19.8 ms | 22.1 ms | 24.0 ms | 8.4 ms | 29.2 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 212 | -1096.6 ms | -30.6 ms | 3.2 ms | -1775.4 ms | 12.9 ms | 209 | 288 | 1081.4 ms |
| 10 | adapter | 500 | 2650.2 ms | 4817.0 ms | 4995.8 ms | 24.3 ms | 5040.2 ms | 0 | 0 | 1081.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.3 ms | 0.8 ms | 0.9 ms | 2.0% |
| reconstruct | 1000 | 16.4 ms | 18.2 ms | 19.6 ms | 84.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 2.0 ms | 2.6 ms | 3.2 ms | 10.4% |
| store | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 3.1% |
| **pipeline** | 1000 | 19.4 ms | 21.4 ms | 23.2 ms | 100% |

Pipeline p50 19.4 ms of end-to-end p50 20.1 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.4 ms | 0.8 ms | 0.9 ms | 2.1% |
| reconstruct | 500 | 16.3 ms | 17.9 ms | 19.1 ms | 85.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.9 ms | 2.3 ms | 3.0 ms | 10.0% |
| store | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 2.9% |
| **pipeline** | 500 | 19.2 ms | 21.2 ms | 22.5 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 19.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.2 ms | 1.0% |
| reconstruct | 500 | 15.3 ms | 21.1 ms | 25.1 ms | 84.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.9 ms | 4.0 ms | 5.6 ms | 11.8% |
| store | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 3.0% |
| **pipeline** | 500 | 18.0 ms | 25.9 ms | 29.6 ms | 100% |

Pipeline p50 18.0 ms of end-to-end p50 2650.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2632.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:24:07Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/17955 | 310 | 310 | 0/190 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.3 ms | 8.3 ms | 10.8 ms | -10.0 ms | 16.7 ms | 3 | 0 | 5.7 ms |
| 1 | adapter | 1000 | 20.0 ms | 22.5 ms | 26.2 ms | 2.3 ms | 30.7 ms | 0 | 0 | 5.7 ms |
| 1 | basyx | 500 | 7.1 ms | 8.1 ms | 10.1 ms | 2.6 ms | 14.5 ms | 0 | 0 | 5.7 ms |
| 1 | adapter | 500 | 19.7 ms | 22.4 ms | 25.1 ms | 11.0 ms | 28.6 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 190 | -1379.9 ms | -118.1 ms | -16.0 ms | -2440.9 ms | 7.2 ms | 189 | 310 | 1379.0 ms |
| 10 | adapter | 500 | 2729.4 ms | 5000.0 ms | 5189.3 ms | 29.7 ms | 5242.7 ms | 0 | 0 | 1379.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.4 ms | 0.8 ms | 1.0 ms | 2.1% |
| reconstruct | 1000 | 16.7 ms | 18.3 ms | 20.7 ms | 86.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.7 ms | 2.3 ms | 3.0 ms | 9.2% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.5% |
| **pipeline** | 1000 | 19.3 ms | 21.1 ms | 23.6 ms | 100% |

Pipeline p50 19.3 ms of end-to-end p50 20.0 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 2.2% |
| reconstruct | 500 | 16.4 ms | 17.8 ms | 18.7 ms | 86.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.7 ms | 2.2 ms | 2.7 ms | 9.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 2.5% |
| **pipeline** | 500 | 19.1 ms | 20.6 ms | 21.9 ms | 100% |

Pipeline p50 19.1 ms of end-to-end p50 19.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 15.7 ms | 21.0 ms | 24.5 ms | 85.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 3.9 ms | 5.3 ms | 11.3% |
| store | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 2.4% |
| **pipeline** | 500 | 18.3 ms | 25.2 ms | 27.8 ms | 100% |

Pipeline p50 18.3 ms of end-to-end p50 2729.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2711.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:25:56Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.0 ms | 7.9 ms | 9.6 ms | -319.6 ms | 15.3 ms | 23 | 0 | 5.7 ms |
| 1 | adapter | 1000 | 19.8 ms | 21.9 ms | 25.0 ms | -307.6 ms | 36.2 ms | 22 | 0 | 5.7 ms |
| 1 | basyx | 500 | 7.1 ms | 7.9 ms | 9.6 ms | -303.3 ms | 13.2 ms | 22 | 0 | 5.9 ms |
| 1 | adapter | 500 | 20.3 ms | 23.6 ms | 27.3 ms | -290.2 ms | 31.1 ms | 21 | 0 | 5.9 ms |
| 10 | basyx | 198 | -1440.4 ms | -197.3 ms | 5.2 ms | -2303.3 ms | 7.1 ms | 196 | 302 | 1471.3 ms |
| 10 | adapter | 500 | 2790.4 ms | 4951.7 ms | 5142.2 ms | 27.4 ms | 5193.8 ms | 0 | 0 | 1471.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.4 ms | 0.8 ms | 0.9 ms | 2.0% |
| reconstruct | 1000 | 16.5 ms | 17.9 ms | 19.2 ms | 86.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.8 ms | 2.3 ms | 2.9 ms | 9.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.5% |
| **pipeline** | 1000 | 19.2 ms | 20.9 ms | 22.2 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 19.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 2.1% |
| reconstruct | 500 | 16.9 ms | 18.8 ms | 21.0 ms | 85.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 2.5 ms | 3.4 ms | 9.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 2.5% |
| **pipeline** | 500 | 19.7 ms | 21.9 ms | 25.1 ms | 100% |

Pipeline p50 19.7 ms of end-to-end p50 20.3 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.0 ms | 1.0% |
| reconstruct | 500 | 15.4 ms | 22.2 ms | 25.3 ms | 85.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 3.8 ms | 5.4 ms | 11.2% |
| store | 500 | 0.4 ms | 1.0 ms | 1.3 ms | 2.6% |
| **pipeline** | 500 | 18.1 ms | 26.6 ms | 29.6 ms | 100% |

Pipeline p50 18.1 ms of end-to-end p50 2790.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2772.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:28:06Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 7.8 ms | 9.4 ms | -16.1 ms | 18.9 ms | 2 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 20.1 ms | 22.7 ms | 24.7 ms | -4.1 ms | 26.3 ms | 1 | 0 | 5.8 ms |
| 1 | basyx | 500 | 6.9 ms | 7.7 ms | 9.7 ms | 3.5 ms | 12.4 ms | 0 | 0 | 5.8 ms |
| 1 | adapter | 500 | 20.0 ms | 24.4 ms | 27.5 ms | 13.1 ms | 31.6 ms | 0 | 0 | 5.8 ms |
| 10 | basyx | 150 | -1352.2 ms | -172.0 ms | -41.0 ms | -2423.9 ms | 8.5 ms | 149 | 350 | 1372.2 ms |
| 10 | adapter | 500 | 2649.9 ms | 4788.4 ms | 4972.3 ms | 23.9 ms | 5023.3 ms | 0 | 0 | 1372.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 2.1% |
| reconstruct | 1000 | 16.7 ms | 18.3 ms | 19.9 ms | 85.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.8 ms | 2.4 ms | 3.1 ms | 9.5% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 2.6% |
| **pipeline** | 1000 | 19.5 ms | 21.2 ms | 22.8 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 20.1 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 2.1% |
| reconstruct | 500 | 16.6 ms | 18.1 ms | 19.5 ms | 85.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.7 ms | 2.4 ms | 3.4 ms | 9.4% |
| store | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 2.6% |
| **pipeline** | 500 | 19.3 ms | 21.0 ms | 23.1 ms | 100% |

Pipeline p50 19.3 ms of end-to-end p50 20.0 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 1.0% |
| reconstruct | 500 | 15.2 ms | 19.8 ms | 22.6 ms | 85.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.7 ms | 3.7 ms | 4.3 ms | 10.8% |
| store | 500 | 0.4 ms | 0.9 ms | 1.4 ms | 2.6% |
| **pipeline** | 500 | 17.6 ms | 23.1 ms | 25.3 ms | 100% |

Pipeline p50 17.6 ms of end-to-end p50 2649.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2632.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:29:54Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/14196 | 331 | 331 | 0/169 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.8 ms | 7.9 ms | 10.2 ms | 0.0 ms | 14.4 ms | 0 | 0 | 5.6 ms |
| 1 | adapter | 1000 | 19.9 ms | 22.4 ms | 26.4 ms | 9.7 ms | 30.2 ms | 0 | 0 | 5.6 ms |
| 1 | basyx | 500 | 6.8 ms | 7.7 ms | 9.8 ms | 0.0 ms | 11.2 ms | 0 | 0 | 5.6 ms |
| 1 | adapter | 500 | 20.2 ms | 24.5 ms | 26.1 ms | 11.4 ms | 27.6 ms | 0 | 0 | 5.6 ms |
| 10 | basyx | 169 | -1518.4 ms | -217.1 ms | -53.5 ms | -2406.3 ms | -49.2 ms | 169 | 331 | 1372.9 ms |
| 10 | adapter | 500 | 2648.2 ms | 4805.7 ms | 4990.1 ms | 22.7 ms | 5041.7 ms | 0 | 0 | 1372.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.4 ms | 0.8 ms | 0.9 ms | 2.1% |
| reconstruct | 1000 | 16.6 ms | 17.9 ms | 18.9 ms | 86.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 1.7 ms | 2.2 ms | 2.7 ms | 9.1% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.4 ms | 2.7% |
| **pipeline** | 1000 | 19.3 ms | 20.7 ms | 22.0 ms | 100% |

Pipeline p50 19.3 ms of end-to-end p50 19.9 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 2.1% |
| reconstruct | 500 | 16.5 ms | 18.2 ms | 20.0 ms | 86.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.8 ms | 2.2 ms | 2.7 ms | 9.2% |
| store | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 2.6% |
| **pipeline** | 500 | 19.2 ms | 21.1 ms | 23.1 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 20.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 1.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 15.3 ms | 19.4 ms | 21.9 ms | 85.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 1.7 ms | 3.8 ms | 4.6 ms | 11.1% |
| store | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 2.5% |
| **pipeline** | 500 | 17.8 ms | 22.9 ms | 25.7 ms | 100% |

Pipeline p50 17.8 ms of end-to-end p50 2648.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2630.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

