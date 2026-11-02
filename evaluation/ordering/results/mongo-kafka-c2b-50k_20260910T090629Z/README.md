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

Where a cell shows fewer **events** than **commits** on an MQTT run, part of the gap is transport, not publisher: BaSyx' MQTT feature publishes at QoS 0, so the broker is free to drop under load, and a subscription cannot ask for more than was published. Each dropped message either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the publisher's own loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:07:25Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11026 | 351 | 351 | 0/149 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 4.9 ms | 7.4 ms | -1.1 ms | 11.3 ms | 2 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 6.8 ms | 9.2 ms | 11.2 ms | 0.0 ms | 16.3 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.3 ms | 3.2 ms | 4.3 ms | -4.6 ms | 10.2 ms | 6 | 0 | 4.0 ms |
| 1 | adapter | 500 | 6.5 ms | 8.4 ms | 10.3 ms | 2.1 ms | 12.8 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 149 | -259.4 ms | -42.3 ms | -13.7 ms | -371.1 ms | -8.6 ms | 149 | 351 | 267.2 ms |
| 10 | adapter | 500 | 836.0 ms | 1440.4 ms | 1500.7 ms | 6.6 ms | 1517.9 ms | 0 | 0 | 267.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 1.9% |
| reconstruct | 1000 | 5.3 ms | 6.3 ms | 7.7 ms | 77.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.8 ms | 1.1 ms | 2.0 ms | 12.0% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.4 ms | 8.1% |
| **pipeline** | 1000 | 6.8 ms | 8.5 ms | 10.0 ms | 100% |

Pipeline p50 6.8 ms of end-to-end p50 6.8 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 1.9% |
| reconstruct | 500 | 5.2 ms | 6.0 ms | 7.5 ms | 80.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.6 ms | 10.3% |
| store | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 6.9% |
| **pipeline** | 500 | 6.4 ms | 7.7 ms | 9.1 ms | 100% |

Pipeline p50 6.4 ms of end-to-end p50 6.5 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 4.7 ms | 7.0 ms | 8.6 ms | 81.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 1.3 ms | 2.3 ms | 10.1% |
| store | 500 | 0.4 ms | 0.9 ms | 1.6 ms | 7.6% |
| **pipeline** | 500 | 5.7 ms | 9.1 ms | 11.6 ms | 100% |

Pipeline p50 5.7 ms of end-to-end p50 836.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 830.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:08:46Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9730 | 360 | 360 | 0/140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 2.8 ms | 5.0 ms | -2.7 ms | 9.4 ms | 7 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 6.6 ms | 9.3 ms | 11.4 ms | 2.1 ms | 14.9 ms | 0 | 0 | 4.1 ms |
| 1 | basyx | 500 | 0.5 ms | 2.5 ms | 4.6 ms | -1.8 ms | 6.8 ms | 5 | 0 | 4.2 ms |
| 1 | adapter | 500 | 6.6 ms | 9.3 ms | 11.6 ms | 1.6 ms | 13.7 ms | 0 | 0 | 4.2 ms |
| 10 | basyx | 140 | -393.0 ms | -52.5 ms | -11.2 ms | -576.1 ms | 0.5 ms | 139 | 360 | 390.6 ms |
| 10 | adapter | 500 | 721.0 ms | 1380.3 ms | 1445.3 ms | 5.2 ms | 1457.7 ms | 0 | 0 | 390.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.4 ms | 0.4 ms | 2.0% |
| reconstruct | 1000 | 5.3 ms | 6.5 ms | 7.8 ms | 83.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 8.6% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.3 ms | 6.3% |
| **pipeline** | 1000 | 6.4 ms | 8.2 ms | 9.4 ms | 100% |

Pipeline p50 6.4 ms of end-to-end p50 6.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 1.9% |
| reconstruct | 500 | 5.2 ms | 6.1 ms | 7.4 ms | 83.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.6 ms | 8.1% |
| store | 500 | 0.3 ms | 0.6 ms | 1.2 ms | 6.0% |
| **pipeline** | 500 | 6.2 ms | 7.7 ms | 8.8 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 6.6 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.8% |
| reconstruct | 500 | 4.5 ms | 6.1 ms | 7.3 ms | 85.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 7.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 6.1% |
| **pipeline** | 500 | 5.3 ms | 7.4 ms | 9.0 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 721.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 715.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:10:04Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10731 | 353 | 353 | 0/147 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.6 ms | 4.4 ms | -3.5 ms | 6.0 ms | 12 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 7.0 ms | 10.2 ms | 11.9 ms | 1.7 ms | 14.7 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 2.5 ms | 4.0 ms | -4.9 ms | 5.5 ms | 9 | 0 | 4.0 ms |
| 1 | adapter | 500 | 6.9 ms | 10.5 ms | 12.2 ms | 0.5 ms | 13.4 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 147 | -421.3 ms | -82.9 ms | -33.0 ms | -558.7 ms | -25.7 ms | 147 | 353 | 411.9 ms |
| 10 | adapter | 500 | 767.5 ms | 1467.9 ms | 1528.9 ms | 6.5 ms | 1546.7 ms | 0 | 0 | 411.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.4 ms | 0.5 ms | 2.3% |
| reconstruct | 1000 | 5.2 ms | 6.1 ms | 7.6 ms | 83.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.5 ms | 7.8% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.5 ms | 6.3% |
| **pipeline** | 1000 | 6.3 ms | 7.7 ms | 8.9 ms | 100% |

Pipeline p50 6.3 ms of end-to-end p50 7.0 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.5 ms | 2.2% |
| reconstruct | 500 | 5.3 ms | 6.1 ms | 7.5 ms | 83.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.6 ms | 7.9% |
| store | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 6.1% |
| **pipeline** | 500 | 6.3 ms | 7.6 ms | 8.9 ms | 100% |

Pipeline p50 6.3 ms of end-to-end p50 6.9 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 4.5 ms | 6.2 ms | 7.7 ms | 85.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 7.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 6.0% |
| **pipeline** | 500 | 5.3 ms | 7.4 ms | 8.7 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 767.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 762.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:11:21Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8778 | 367 | 367 | 0/133 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.1 ms | 4.1 ms | -3.1 ms | 11.6 ms | 9 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 6.9 ms | 11.4 ms | 13.4 ms | 2.1 ms | 23.3 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 0.5 ms | 2.1 ms | 3.7 ms | 0.0 ms | 6.9 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 500 | 8.0 ms | 14.1 ms | 16.1 ms | 2.6 ms | 17.9 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 133 | -379.8 ms | -53.1 ms | -7.3 ms | -556.6 ms | 1.6 ms | 132 | 367 | 379.2 ms |
| 10 | adapter | 500 | 790.6 ms | 1441.7 ms | 1499.7 ms | 9.7 ms | 1515.4 ms | 0 | 0 | 379.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.5 ms | 2.1% |
| reconstruct | 1000 | 5.2 ms | 6.0 ms | 7.4 ms | 83.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.7 ms | 1.1 ms | 8.1% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 6.4% |
| **pipeline** | 1000 | 6.2 ms | 7.3 ms | 8.8 ms | 100% |

Pipeline p50 6.2 ms of end-to-end p50 6.9 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.3 ms | 1.9 ms | 2.3% |
| reconstruct | 500 | 5.1 ms | 6.0 ms | 7.7 ms | 83.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.3 ms | 8.0% |
| store | 500 | 0.3 ms | 0.7 ms | 1.8 ms | 6.6% |
| **pipeline** | 500 | 6.1 ms | 7.8 ms | 8.8 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 8.0 ms — the decomposition accounts for about 77% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.9% |
| reconstruct | 500 | 4.5 ms | 6.0 ms | 6.8 ms | 85.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.4 ms | 7.6% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 5.9% |
| **pipeline** | 500 | 5.2 ms | 7.2 ms | 8.0 ms | 100% |

Pipeline p50 5.2 ms of end-to-end p50 790.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 785.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:12:37Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0101% | 1/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.5 ms | 4.5 ms | -2.3 ms | 6.5 ms | 4 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 7.9 ms | 13.8 ms | 15.6 ms | 1.6 ms | 17.8 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 2.0 ms | 3.8 ms | -2.0 ms | 6.0 ms | 9 | 0 | 4.1 ms |
| 1 | adapter | 500 | 8.0 ms | 13.4 ms | 15.7 ms | 2.1 ms | 17.3 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 141 | -367.9 ms | -46.7 ms | -15.0 ms | -584.5 ms | 2.7 ms | 140 | 359 | 367.6 ms |
| 10 | adapter | 500 | 761.3 ms | 1373.7 ms | 1426.6 ms | 7.6 ms | 1441.5 ms | 0 | 0 | 367.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 1.9% |
| reconstruct | 1000 | 5.1 ms | 5.9 ms | 7.5 ms | 83.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.1 ms | 7.9% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.1 ms | 6.3% |
| **pipeline** | 1000 | 6.0 ms | 7.2 ms | 8.7 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 7.9 ms — the decomposition accounts for about 77% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.4 ms | 0.5 ms | 2.2% |
| reconstruct | 500 | 5.1 ms | 6.1 ms | 8.0 ms | 83.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 7.7% |
| store | 500 | 0.3 ms | 0.7 ms | 2.6 ms | 6.4% |
| **pipeline** | 500 | 6.1 ms | 7.8 ms | 8.9 ms | 100% |

Pipeline p50 6.1 ms of end-to-end p50 8.0 ms — the decomposition accounts for about 76% of the measured latency; the remaining 1.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.9% |
| reconstruct | 500 | 4.4 ms | 5.8 ms | 6.7 ms | 85.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.3 ms | 7.5% |
| store | 500 | 0.3 ms | 0.5 ms | 1.1 ms | 6.1% |
| **pipeline** | 500 | 5.1 ms | 6.9 ms | 7.9 ms | 100% |

Pipeline p50 5.1 ms of end-to-end p50 761.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 756.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

