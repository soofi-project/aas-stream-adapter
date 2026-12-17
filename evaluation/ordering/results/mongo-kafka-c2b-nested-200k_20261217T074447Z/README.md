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

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:44:47Z.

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
| 1 | basyx | 1000 | 8.1 ms | 11.0 ms | 13.3 ms | 2.1 ms | 22.7 ms | 0 | 0 | 5.9 ms |
| 1 | adapter | 1000 | 21.4 ms | 25.0 ms | 27.9 ms | 9.7 ms | 34.7 ms | 0 | 0 | 5.9 ms |
| 1 | basyx | 500 | 7.5 ms | 9.6 ms | 12.2 ms | -10.8 ms | 14.3 ms | 1 | 0 | 5.8 ms |
| 1 | adapter | 500 | 21.8 ms | 27.3 ms | 30.7 ms | 1.3 ms | 32.7 ms | 0 | 0 | 5.8 ms |
| 10 | basyx | 190 | -1046.2 ms | -68.5 ms | -19.5 ms | -1858.2 ms | 14.2 ms | 189 | 310 | 1120.3 ms |
| 10 | adapter | 500 | 3157.6 ms | 5983.7 ms | 6986.0 ms | 26.3 ms | 7096.2 ms | 0 | 0 | 1120.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 1.6% |
| reconstruct | 1000 | 18.9 ms | 20.9 ms | 22.6 ms | 90.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.4 ms | 2.1 ms | 4.6% |
| store | 1000 | 0.6 ms | 1.0 ms | 1.9 ms | 3.0% |
| **pipeline** | 1000 | 20.8 ms | 23.0 ms | 24.6 ms | 100% |

Pipeline p50 20.8 ms of end-to-end p50 21.4 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 1.7% |
| reconstruct | 500 | 18.8 ms | 20.9 ms | 22.1 ms | 91.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.0 ms | 1.9 ms | 4.0% |
| store | 500 | 0.5 ms | 1.0 ms | 1.9 ms | 2.8% |
| **pipeline** | 500 | 20.6 ms | 22.9 ms | 24.0 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 21.8 ms — the decomposition accounts for about 94% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 0.9% |
| reconstruct | 500 | 17.6 ms | 34.6 ms | 60.5 ms | 92.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.3 ms | 2.6 ms | 4.1% |
| store | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 2.6% |
| **pipeline** | 500 | 19.1 ms | 37.3 ms | 62.0 ms | 100% |

Pipeline p50 19.1 ms of end-to-end p50 3157.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3138.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:46:37Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/13695 | 334 | 334 | 0/166 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.1 ms | 9.0 ms | 11.8 ms | -8.5 ms | 14.1 ms | 1 | 0 | 5.7 ms |
| 1 | adapter | 1000 | 85.1 ms | 116.0 ms | 126.3 ms | 19.9 ms | 130.9 ms | 0 | 0 | 5.7 ms |
| 1 | basyx | 500 | 6.9 ms | 9.1 ms | 10.7 ms | 3.4 ms | 14.3 ms | 0 | 0 | 5.7 ms |
| 1 | adapter | 500 | 98.5 ms | 146.5 ms | 156.9 ms | 19.5 ms | 166.1 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 166 | -1782.1 ms | -241.5 ms | -48.1 ms | -2870.3 ms | -22.1 ms | 166 | 334 | 1758.0 ms |
| 10 | adapter | 500 | 3001.8 ms | 5723.3 ms | 5974.3 ms | 27.6 ms | 6034.6 ms | 0 | 0 | 1758.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.2 ms | 0.8 ms | 1.1 ms | 1.4% |
| reconstruct | 1000 | 19.0 ms | 21.3 ms | 23.0 ms | 92.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.3 ms | 2.6 ms | 3.6% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.9 ms | 2.2% |
| **pipeline** | 1000 | 20.5 ms | 23.0 ms | 25.1 ms | 100% |

Pipeline p50 20.5 ms of end-to-end p50 85.1 ms — the decomposition accounts for about 24% of the measured latency; the remaining 64.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.2 ms | 0.9 ms | 1.2 ms | 1.5% |
| reconstruct | 500 | 18.9 ms | 21.1 ms | 22.3 ms | 93.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 1.9 ms | 3.4% |
| store | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 2.2% |
| **pipeline** | 500 | 20.3 ms | 22.7 ms | 23.9 ms | 100% |

Pipeline p50 20.3 ms of end-to-end p50 98.5 ms — the decomposition accounts for about 21% of the measured latency; the remaining 78.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 18.0 ms | 24.2 ms | 28.9 ms | 93.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.3 ms | 3.4% |
| store | 500 | 0.4 ms | 0.9 ms | 2.2 ms | 2.3% |
| **pipeline** | 500 | 19.2 ms | 25.8 ms | 30.4 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 3001.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2982.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:48:22Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0206% | 3/14535 | 329 | 329 | 0/171 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.3 ms | 8.6 ms | 10.5 ms | -22.1 ms | 14.5 ms | 24 | 0 | 6.6 ms |
| 1 | adapter | 1000 | 152.6 ms | 275.4 ms | 297.3 ms | 29.2 ms | 315.0 ms | 0 | 0 | 6.6 ms |
| 1 | basyx | 500 | 6.9 ms | 8.7 ms | 10.2 ms | -17.0 ms | 11.3 ms | 10 | 0 | 6.0 ms |
| 1 | adapter | 500 | 105.5 ms | 152.2 ms | 161.8 ms | 14.8 ms | 165.3 ms | 0 | 0 | 6.0 ms |
| 10 | basyx | 171 | -1990.7 ms | -343.1 ms | -82.4 ms | -3178.1 ms | 6.0 ms | 170 | 329 | 1971.8 ms |
| 10 | adapter | 500 | 2727.1 ms | 5293.7 ms | 5497.8 ms | 23.4 ms | 5548.8 ms | 0 | 0 | 1971.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.2 ms | 0.8 ms | 1.3 ms | 1.4% |
| reconstruct | 1000 | 20.7 ms | 26.8 ms | 31.8 ms | 92.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.7 ms | 1.4 ms | 2.0 ms | 3.5% |
| store | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 2.1% |
| **pipeline** | 1000 | 22.2 ms | 28.7 ms | 33.9 ms | 100% |

Pipeline p50 22.2 ms of end-to-end p50 152.6 ms — the decomposition accounts for about 15% of the measured latency; the remaining 130.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.2 ms | 0.8 ms | 1.2 ms | 1.6% |
| reconstruct | 500 | 19.4 ms | 21.5 ms | 22.5 ms | 92.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.5 ms | 2.6 ms | 3.6% |
| store | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 2.1% |
| **pipeline** | 500 | 20.9 ms | 23.4 ms | 24.5 ms | 100% |

Pipeline p50 20.9 ms of end-to-end p50 105.5 ms — the decomposition accounts for about 20% of the measured latency; the remaining 84.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 17.7 ms | 23.2 ms | 27.4 ms | 93.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.6 ms | 3.5% |
| store | 500 | 0.4 ms | 0.7 ms | 1.6 ms | 2.3% |
| **pipeline** | 500 | 19.0 ms | 24.8 ms | 28.9 ms | 100% |

Pipeline p50 19.0 ms of end-to-end p50 2727.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2708.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:50:11Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0084% | 1/11935 | 345 | 345 | 0/155 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 8.0 ms | 9.7 ms | -13.4 ms | 18.4 ms | 19 | 0 | 5.8 ms |
| 1 | adapter | 1000 | 171.6 ms | 199.2 ms | 214.0 ms | 20.0 ms | 225.1 ms | 0 | 0 | 5.8 ms |
| 1 | basyx | 500 | 6.9 ms | 8.3 ms | 10.1 ms | -18.5 ms | 14.0 ms | 17 | 0 | 5.9 ms |
| 1 | adapter | 500 | 144.1 ms | 168.6 ms | 173.9 ms | 19.6 ms | 177.0 ms | 0 | 0 | 5.9 ms |
| 10 | basyx | 155 | -2208.0 ms | -200.9 ms | -43.3 ms | -3550.9 ms | 7.0 ms | 154 | 345 | 2023.7 ms |
| 10 | adapter | 500 | 2725.6 ms | 5068.6 ms | 5288.5 ms | 29.0 ms | 5348.3 ms | 0 | 0 | 2023.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.2 ms | 0.7 ms | 1.0 ms | 1.2% |
| reconstruct | 1000 | 18.9 ms | 21.2 ms | 23.0 ms | 93.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.3 ms | 1.8 ms | 3.5% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.1% |
| **pipeline** | 1000 | 20.3 ms | 22.8 ms | 24.7 ms | 100% |

Pipeline p50 20.3 ms of end-to-end p50 171.6 ms — the decomposition accounts for about 12% of the measured latency; the remaining 151.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.2 ms | 0.8 ms | 1.3 ms | 1.4% |
| reconstruct | 500 | 19.3 ms | 22.1 ms | 24.5 ms | 93.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.4 ms | 2.1 ms | 3.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 2.1% |
| **pipeline** | 500 | 20.7 ms | 24.0 ms | 26.6 ms | 100% |

Pipeline p50 20.7 ms of end-to-end p50 144.1 ms — the decomposition accounts for about 14% of the measured latency; the remaining 123.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.8% |
| reconstruct | 500 | 17.8 ms | 24.0 ms | 26.5 ms | 93.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 2.4 ms | 3.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.7 ms | 2.3% |
| **pipeline** | 500 | 19.1 ms | 25.6 ms | 28.1 ms | 100% |

Pipeline p50 19.1 ms of end-to-end p50 2725.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2706.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:51:56Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0074% | 1/13530 | 335 | 335 | 0/165 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.8 ms | 7.7 ms | 8.6 ms | -15.6 ms | 12.4 ms | 17 | 0 | 5.9 ms |
| 1 | adapter | 1000 | 197.4 ms | 250.3 ms | 257.5 ms | 17.3 ms | 271.4 ms | 0 | 0 | 5.9 ms |
| 1 | basyx | 500 | 6.9 ms | 8.4 ms | 10.2 ms | -12.8 ms | 12.9 ms | 8 | 0 | 6.1 ms |
| 1 | adapter | 500 | 179.8 ms | 203.3 ms | 211.6 ms | 19.7 ms | 221.1 ms | 0 | 0 | 6.1 ms |
| 10 | basyx | 165 | -2195.6 ms | -330.9 ms | -100.8 ms | -3372.5 ms | -80.1 ms | 165 | 335 | 2032.3 ms |
| 10 | adapter | 500 | 2674.7 ms | 5206.5 ms | 5422.1 ms | 27.6 ms | 5484.2 ms | 0 | 0 | 2032.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.2 ms | 0.7 ms | 1.1 ms | 1.3% |
| reconstruct | 1000 | 19.0 ms | 21.3 ms | 23.5 ms | 93.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.2 ms | 1.7 ms | 3.5% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 2.1% |
| **pipeline** | 1000 | 20.4 ms | 22.8 ms | 24.9 ms | 100% |

Pipeline p50 20.4 ms of end-to-end p50 197.4 ms — the decomposition accounts for about 10% of the measured latency; the remaining 177.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 1.3% |
| reconstruct | 500 | 19.7 ms | 22.5 ms | 24.4 ms | 93.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.3 ms | 2.5 ms | 3.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.6 ms | 2.1% |
| **pipeline** | 500 | 21.1 ms | 24.1 ms | 26.1 ms | 100% |

Pipeline p50 21.1 ms of end-to-end p50 179.8 ms — the decomposition accounts for about 12% of the measured latency; the remaining 158.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 0.9% |
| reconstruct | 500 | 17.8 ms | 23.0 ms | 28.1 ms | 93.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.9 ms | 3.4% |
| store | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 2.1% |
| **pipeline** | 500 | 19.0 ms | 24.6 ms | 29.6 ms | 100% |

Pipeline p50 19.0 ms of end-to-end p50 2674.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2655.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

