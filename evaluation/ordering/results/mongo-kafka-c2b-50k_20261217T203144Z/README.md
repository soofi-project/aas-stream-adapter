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

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:31:44Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0075% | 2/26796 | 268 | 268 | 0/232 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.3 ms | 7.9 ms | 8.9 ms | 4.6 ms | 20.8 ms | 0 | 0 | 2.0 ms |
| 1 | adapter | 1000 | 6.1 ms | 7.9 ms | 9.3 ms | 4.0 ms | 20.9 ms | 0 | 0 | 2.0 ms |
| 1 | basyx | 500 | 5.8 ms | 6.3 ms | 6.7 ms | 3.9 ms | 23.9 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 5.8 ms | 7.7 ms | 8.8 ms | 4.4 ms | 11.1 ms | 0 | 0 | 1.8 ms |
| 10 | basyx | 232 | -252.6 ms | -35.0 ms | -10.9 ms | -541.1 ms | 1.7 ms | 231 | 268 | 254.7 ms |
| 10 | adapter | 500 | 845.1 ms | 1455.9 ms | 1500.9 ms | 7.3 ms | 1510.9 ms | 0 | 0 | 254.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 0.9% |
| reconstruct | 1000 | 5.1 ms | 6.6 ms | 7.7 ms | 84.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 8.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 5.6% |
| **pipeline** | 1000 | 6.0 ms | 7.7 ms | 8.9 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 0.9% |
| reconstruct | 500 | 5.1 ms | 6.5 ms | 7.3 ms | 88.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 6.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 4.4% |
| **pipeline** | 500 | 5.7 ms | 7.3 ms | 8.4 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 6.0 ms | 7.0 ms | 89.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 5.8% |
| store | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 4.4% |
| **pipeline** | 500 | 4.8 ms | 7.0 ms | 7.7 ms | 100% |

Pipeline p50 4.8 ms of end-to-end p50 845.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 840.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:33:05Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0027% | 1/37401 | 226 | 226 | 0/274 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.9 ms | 6.3 ms | 4.0 ms | 13.4 ms | 0 | 0 | 1.9 ms |
| 1 | adapter | 1000 | 5.7 ms | 8.3 ms | 9.8 ms | 3.7 ms | 13.4 ms | 0 | 0 | 1.9 ms |
| 1 | basyx | 500 | 5.4 ms | 5.6 ms | 5.7 ms | 4.2 ms | 10.9 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 5.7 ms | 9.0 ms | 10.5 ms | 4.2 ms | 12.8 ms | 0 | 0 | 1.8 ms |
| 10 | basyx | 274 | -408.7 ms | -51.0 ms | -9.9 ms | -694.7 ms | 6.2 ms | 273 | 226 | 411.9 ms |
| 10 | adapter | 500 | 725.5 ms | 1423.3 ms | 1465.9 ms | 6.7 ms | 1477.2 ms | 0 | 0 | 411.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.2 ms | 1.0% |
| reconstruct | 1000 | 5.1 ms | 6.9 ms | 7.9 ms | 89.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 5.6% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 3.5% |
| **pipeline** | 1000 | 5.6 ms | 7.7 ms | 8.9 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 5.2 ms | 7.5 ms | 8.0 ms | 91.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 4.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 3.0% |
| **pipeline** | 500 | 5.6 ms | 8.2 ms | 8.7 ms | 100% |

Pipeline p50 5.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 6.0 ms | 6.4 ms | 90.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 4.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 3.8% |
| **pipeline** | 500 | 4.7 ms | 6.6 ms | 7.1 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 725.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 720.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:34:23Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33153 | 242 | 242 | 0/258 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.3 ms | 5.6 ms | 5.9 ms | 4.3 ms | 12.7 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 1000 | 5.8 ms | 9.1 ms | 10.9 ms | 4.3 ms | 13.1 ms | 0 | 0 | 1.8 ms |
| 1 | basyx | 500 | 5.3 ms | 5.5 ms | 5.7 ms | 4.1 ms | 12.8 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 500 | 5.6 ms | 6.9 ms | 8.7 ms | 4.3 ms | 12.8 ms | 0 | 0 | 1.8 ms |
| 10 | basyx | 258 | -397.0 ms | -57.4 ms | -18.3 ms | -688.5 ms | -10.3 ms | 258 | 242 | 393.9 ms |
| 10 | adapter | 500 | 738.2 ms | 1438.1 ms | 1487.1 ms | 8.7 ms | 1499.4 ms | 0 | 0 | 393.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 1.2% |
| reconstruct | 1000 | 5.2 ms | 7.3 ms | 8.1 ms | 91.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 4.8% |
| store | 1000 | 0.1 ms | 0.3 ms | 0.3 ms | 2.8% |
| **pipeline** | 1000 | 5.7 ms | 8.1 ms | 8.9 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 5.8 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 5.0 ms | 5.8 ms | 7.1 ms | 91.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 4.9% |
| store | 500 | 0.2 ms | 0.2 ms | 0.4 ms | 3.0% |
| **pipeline** | 500 | 5.5 ms | 6.5 ms | 8.2 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 6.0 ms | 6.3 ms | 90.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 4.7% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 3.8% |
| **pipeline** | 500 | 4.7 ms | 6.6 ms | 7.1 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 738.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 733.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:35:39Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0031% | 1/32385 | 245 | 245 | 0/255 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.3 ms | 5.6 ms | 5.9 ms | 0.6 ms | 17.1 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 1000 | 5.7 ms | 7.8 ms | 9.3 ms | 0.2 ms | 17.3 ms | 0 | 0 | 1.7 ms |
| 1 | basyx | 500 | 5.3 ms | 5.5 ms | 5.5 ms | 3.9 ms | 5.6 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 5.5 ms | 5.9 ms | 6.7 ms | 4.4 ms | 8.0 ms | 0 | 0 | 1.7 ms |
| 10 | basyx | 255 | -413.8 ms | -59.7 ms | -15.3 ms | -706.1 ms | -10.8 ms | 255 | 245 | 415.3 ms |
| 10 | adapter | 500 | 790.1 ms | 1477.2 ms | 1523.5 ms | 7.2 ms | 1536.4 ms | 0 | 0 | 415.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 1000 | 5.0 ms | 6.4 ms | 7.6 ms | 91.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.6 ms | 4.7% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 2.9% |
| **pipeline** | 1000 | 5.5 ms | 7.1 ms | 8.7 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.8% |
| reconstruct | 500 | 4.9 ms | 5.4 ms | 6.0 ms | 91.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 4.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 2.8% |
| **pipeline** | 500 | 5.4 ms | 5.8 ms | 6.4 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 6.0 ms | 6.3 ms | 90.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.2 ms | 4.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.7 ms | 3.7% |
| **pipeline** | 500 | 4.7 ms | 6.7 ms | 7.3 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 790.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 785.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:36:56Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/41328 | 212 | 212 | 0/288 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.3 ms | 5.6 ms | 5.8 ms | 4.3 ms | 10.9 ms | 0 | 0 | 1.8 ms |
| 1 | adapter | 1000 | 5.6 ms | 8.0 ms | 9.9 ms | 4.1 ms | 18.9 ms | 0 | 0 | 1.8 ms |
| 1 | basyx | 500 | 5.3 ms | 5.5 ms | 5.6 ms | 4.2 ms | 15.3 ms | 0 | 0 | 1.7 ms |
| 1 | adapter | 500 | 5.6 ms | 9.0 ms | 15.3 ms | 4.1 ms | 17.5 ms | 0 | 0 | 1.7 ms |
| 10 | basyx | 288 | -453.0 ms | -102.1 ms | -20.9 ms | -702.3 ms | -13.3 ms | 288 | 212 | 390.4 ms |
| 10 | adapter | 500 | 761.6 ms | 1478.9 ms | 1530.7 ms | 10.7 ms | 1545.7 ms | 0 | 0 | 390.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 1000 | 5.1 ms | 6.6 ms | 7.7 ms | 90.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 5.0% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 3.3% |
| **pipeline** | 1000 | 5.5 ms | 7.4 ms | 8.6 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| reconstruct | 500 | 5.0 ms | 6.6 ms | 8.0 ms | 91.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 4.7% |
| store | 500 | 0.2 ms | 0.2 ms | 0.4 ms | 3.0% |
| **pipeline** | 500 | 5.5 ms | 7.2 ms | 8.6 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.6 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.7% |
| reconstruct | 500 | 4.3 ms | 6.0 ms | 6.4 ms | 91.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 4.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 3.4% |
| **pipeline** | 500 | 4.7 ms | 6.5 ms | 7.0 ms | 100% |

Pipeline p50 4.7 ms of end-to-end p50 761.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 756.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

