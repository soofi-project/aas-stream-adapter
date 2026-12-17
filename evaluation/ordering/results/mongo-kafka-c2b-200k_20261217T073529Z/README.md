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

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:35:29Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.8 ms | 9.4 ms | 11.1 ms | -5.8 ms | 15.4 ms | 3 | 0 | 5.3 ms |
| 1 | adapter | 1000 | 1851.0 ms | 4136.1 ms | 4311.3 ms | 20.8 ms | 4349.6 ms | 0 | 0 | 5.3 ms |
| 1 | basyx | 500 | 5.9 ms | 7.5 ms | 10.7 ms | 0.0 ms | 14.7 ms | 0 | 0 | 5.2 ms |
| 1 | adapter | 500 | 1667.0 ms | 2871.2 ms | 2939.6 ms | 18.8 ms | 2950.9 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 141 | -1399.3 ms | -152.5 ms | -22.3 ms | -2847.5 ms | 6.9 ms | 140 | 359 | 1540.1 ms |
| 10 | adapter | 500 | 3134.0 ms | 5642.0 ms | 5880.3 ms | 21.0 ms | 5948.2 ms | 0 | 0 | 1540.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 18.4 ms | 21.0 ms | 22.6 ms | 91.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.8 ms | 1.6 ms | 2.6 ms | 4.6% |
| store | 1000 | 0.5 ms | 1.3 ms | 2.0 ms | 3.0% |
| **pipeline** | 1000 | 20.1 ms | 23.1 ms | 25.3 ms | 100% |

Pipeline p50 20.1 ms of end-to-end p50 1851.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1830.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.6 ms | 0.9% |
| reconstruct | 500 | 17.9 ms | 20.4 ms | 22.5 ms | 92.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.2 ms | 2.5 ms | 4.0% |
| store | 500 | 0.4 ms | 0.7 ms | 1.3 ms | 2.5% |
| **pipeline** | 500 | 19.2 ms | 22.2 ms | 23.7 ms | 100% |

Pipeline p50 19.2 ms of end-to-end p50 1667.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1647.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.9% |
| reconstruct | 500 | 17.2 ms | 21.1 ms | 24.8 ms | 92.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.2 ms | 2.4 ms | 4.2% |
| store | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.7% |
| **pipeline** | 500 | 18.6 ms | 23.1 ms | 26.5 ms | 100% |

Pipeline p50 18.6 ms of end-to-end p50 3134.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3115.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:37:12Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.8 ms | 7.4 ms | 10.0 ms | 0.0 ms | 13.2 ms | 0 | 0 | 5.3 ms |
| 1 | adapter | 1000 | 3534.1 ms | 6457.1 ms | 6700.5 ms | 20.1 ms | 6760.1 ms | 0 | 0 | 5.3 ms |
| 1 | basyx | 500 | 5.3 ms | 7.6 ms | 10.0 ms | -11.5 ms | 12.1 ms | 3 | 0 | 5.0 ms |
| 1 | adapter | 500 | 1994.7 ms | 3351.1 ms | 3449.8 ms | 21.5 ms | 3464.2 ms | 0 | 0 | 5.0 ms |
| 10 | basyx | 139 | -1433.1 ms | -177.9 ms | -23.6 ms | -2917.8 ms | -9.5 ms | 139 | 361 | 1539.2 ms |
| 10 | adapter | 500 | 3108.5 ms | 5632.8 ms | 5850.0 ms | 26.5 ms | 5907.8 ms | 0 | 0 | 1539.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 18.1 ms | 21.2 ms | 22.7 ms | 93.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.0 ms | 2.4 ms | 3.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 2.0 ms | 2.3% |
| **pipeline** | 1000 | 19.4 ms | 22.7 ms | 24.3 ms | 100% |

Pipeline p50 19.4 ms of end-to-end p50 3534.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3514.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 0.9% |
| reconstruct | 500 | 17.6 ms | 20.4 ms | 22.3 ms | 93.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.9 ms | 3.2% |
| store | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 2.0% |
| **pipeline** | 500 | 18.7 ms | 21.7 ms | 23.5 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 1994.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1976.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 17.1 ms | 20.0 ms | 22.2 ms | 93.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.5 ms | 3.4% |
| store | 500 | 0.4 ms | 0.6 ms | 1.2 ms | 2.2% |
| **pipeline** | 500 | 18.2 ms | 21.4 ms | 23.9 ms | 100% |

Pipeline p50 18.2 ms of end-to-end p50 3108.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3090.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:38:55Z.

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
| 1 | basyx | 1000 | 5.3 ms | 7.2 ms | 10.5 ms | -11.8 ms | 14.0 ms | 8 | 0 | 5.1 ms |
| 1 | adapter | 1000 | 3906.4 ms | 6690.6 ms | 6879.5 ms | 22.4 ms | 6928.0 ms | 0 | 0 | 5.1 ms |
| 1 | basyx | 500 | 5.3 ms | 7.1 ms | 9.7 ms | 1.0 ms | 12.4 ms | 0 | 0 | 5.2 ms |
| 1 | adapter | 500 | 1910.0 ms | 3315.6 ms | 3435.8 ms | 20.0 ms | 3451.9 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 150 | -1533.0 ms | -173.2 ms | -25.9 ms | -2922.0 ms | 5.3 ms | 149 | 350 | 1546.0 ms |
| 10 | adapter | 500 | 3025.8 ms | 5517.8 ms | 5727.7 ms | 19.9 ms | 5782.5 ms | 0 | 0 | 1546.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 17.6 ms | 20.2 ms | 21.6 ms | 93.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.5 ms | 3.2% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.6 ms | 2.1% |
| **pipeline** | 1000 | 18.7 ms | 21.7 ms | 23.0 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 3906.4 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3887.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 0.9% |
| reconstruct | 500 | 17.7 ms | 20.1 ms | 22.6 ms | 93.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 0.9 ms | 2.4 ms | 3.3% |
| store | 500 | 0.4 ms | 0.6 ms | 1.3 ms | 2.1% |
| **pipeline** | 500 | 18.8 ms | 21.3 ms | 23.6 ms | 100% |

Pipeline p50 18.8 ms of end-to-end p50 1910.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1891.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 16.9 ms | 20.5 ms | 22.9 ms | 92.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 3.0 ms | 3.7% |
| store | 500 | 0.4 ms | 0.7 ms | 1.2 ms | 2.4% |
| **pipeline** | 500 | 18.1 ms | 22.0 ms | 24.2 ms | 100% |

Pipeline p50 18.1 ms of end-to-end p50 3025.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3007.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:40:36Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.4 ms | 7.0 ms | 10.2 ms | -20.1 ms | 12.9 ms | 4 | 0 | 5.1 ms |
| 1 | adapter | 1000 | 3953.2 ms | 6896.5 ms | 7096.4 ms | 22.5 ms | 7141.7 ms | 0 | 0 | 5.1 ms |
| 1 | basyx | 500 | 5.3 ms | 7.4 ms | 10.1 ms | -13.4 ms | 12.6 ms | 5 | 0 | 5.2 ms |
| 1 | adapter | 500 | 2010.8 ms | 3456.8 ms | 3562.4 ms | 17.3 ms | 3583.4 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 123 | -1360.7 ms | -209.4 ms | -60.1 ms | -2930.6 ms | -24.9 ms | 123 | 377 | 1567.0 ms |
| 10 | adapter | 500 | 3096.9 ms | 5761.5 ms | 5992.5 ms | 22.9 ms | 6051.2 ms | 0 | 0 | 1567.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.4 ms | 0.7 ms | 0.9% |
| reconstruct | 1000 | 17.7 ms | 20.6 ms | 22.7 ms | 94.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.8 ms | 3.1% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.2 ms | 2.0% |
| **pipeline** | 1000 | 18.9 ms | 21.8 ms | 23.9 ms | 100% |

Pipeline p50 18.9 ms of end-to-end p50 3953.2 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3934.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 0.9% |
| reconstruct | 500 | 17.6 ms | 19.9 ms | 21.5 ms | 93.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.5 ms | 3.1% |
| store | 500 | 0.3 ms | 0.7 ms | 1.3 ms | 2.0% |
| **pipeline** | 500 | 18.7 ms | 21.2 ms | 22.7 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 2010.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1992.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 0.8% |
| reconstruct | 500 | 17.5 ms | 20.8 ms | 24.1 ms | 93.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 0.9 ms | 2.3 ms | 3.4% |
| store | 500 | 0.4 ms | 0.7 ms | 1.3 ms | 2.2% |
| **pipeline** | 500 | 18.7 ms | 22.2 ms | 25.7 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 3096.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3078.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T07:42:19Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.3 ms | 6.9 ms | 9.1 ms | -14.1 ms | 12.1 ms | 4 | 0 | 5.1 ms |
| 1 | adapter | 1000 | 4069.7 ms | 6900.0 ms | 7146.1 ms | 19.0 ms | 7190.4 ms | 0 | 0 | 5.1 ms |
| 1 | basyx | 500 | 5.2 ms | 6.7 ms | 9.9 ms | -12.8 ms | 19.6 ms | 10 | 0 | 5.1 ms |
| 1 | adapter | 500 | 1994.9 ms | 3490.7 ms | 3602.1 ms | 17.2 ms | 3632.7 ms | 0 | 0 | 5.1 ms |
| 10 | basyx | 127 | -1720.7 ms | -238.6 ms | -124.0 ms | -2947.1 ms | 4.9 ms | 126 | 373 | 1543.8 ms |
| 10 | adapter | 500 | 3148.8 ms | 5789.0 ms | 6050.2 ms | 25.9 ms | 6100.7 ms | 0 | 0 | 1543.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.7 ms | 0.9% |
| reconstruct | 1000 | 17.6 ms | 20.0 ms | 21.4 ms | 93.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 1.0 ms | 2.4 ms | 3.2% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.5 ms | 2.1% |
| **pipeline** | 1000 | 18.8 ms | 21.2 ms | 22.8 ms | 100% |

Pipeline p50 18.8 ms of end-to-end p50 4069.7 ms — the decomposition accounts for about 0% of the measured latency; the remaining 4050.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 0.9% |
| reconstruct | 500 | 17.4 ms | 19.9 ms | 21.6 ms | 94.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.7 ms | 3.1% |
| store | 500 | 0.3 ms | 0.5 ms | 1.3 ms | 2.0% |
| **pipeline** | 500 | 18.5 ms | 21.1 ms | 23.1 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 1994.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 1976.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 17.6 ms | 20.8 ms | 23.3 ms | 93.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.6 ms | 3.4% |
| store | 500 | 0.4 ms | 0.7 ms | 2.0 ms | 2.2% |
| **pipeline** | 500 | 18.7 ms | 22.2 ms | 25.1 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 3148.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3130.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

