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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:57:40Z.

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
| 1 | basyx | 1000 | 6.6 ms | 9.5 ms | 13.4 ms | 0.0 ms | 16.4 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 5.7 ms | 7.0 ms | 10.7 ms | 0.0 ms | 14.3 ms | 0 | 0 | 4.1 ms |
| 1 | basyx | 500 | 6.1 ms | 7.0 ms | 10.7 ms | 1.6 ms | 12.6 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 5.5 ms | 6.5 ms | 9.4 ms | 0.0 ms | 12.1 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 139 | -177.7 ms | -3.7 ms | 9.7 ms | -254.3 ms | 11.3 ms | 134 | 361 | 130.3 ms |
| 10 | adapter | 500 | 741.6 ms | 1258.2 ms | 1305.1 ms | 5.9 ms | 1317.7 ms | 0 | 0 | 130.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 1.3% |
| reconstruct | 1000 | 4.3 ms | 5.0 ms | 5.3 ms | 74.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 14.9% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 9.0% |
| **pipeline** | 1000 | 5.8 ms | 6.8 ms | 7.7 ms | 100% |

Pipeline p50 5.8 ms of end-to-end p50 5.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.6 ms | 78.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.7 ms | 0.8 ms | 1.0 ms | 12.4% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 7.8% |
| **pipeline** | 500 | 5.5 ms | 6.2 ms | 6.8 ms | 100% |

Pipeline p50 5.5 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.0% |
| reconstruct | 500 | 3.9 ms | 5.9 ms | 7.3 ms | 80.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 10.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 8.4% |
| **pipeline** | 500 | 5.0 ms | 7.6 ms | 9.4 ms | 100% |

Pipeline p50 5.0 ms of end-to-end p50 741.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 736.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:59:06Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.9 ms | 6.6 ms | 10.3 ms | 0.0 ms | 12.2 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 5.4 ms | 6.4 ms | 10.0 ms | 0.0 ms | 11.8 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 5.7 ms | 6.1 ms | 8.2 ms | 0.0 ms | 12.5 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 5.3 ms | 6.1 ms | 8.1 ms | 0.0 ms | 11.0 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 143 | -187.0 ms | -33.5 ms | -18.6 ms | -301.5 ms | -4.2 ms | 143 | 357 | 183.2 ms |
| 10 | adapter | 500 | 700.3 ms | 1200.8 ms | 1246.4 ms | 6.2 ms | 1259.6 ms | 0 | 0 | 183.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 1.5% |
| reconstruct | 1000 | 4.4 ms | 5.0 ms | 5.7 ms | 81.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 10.4% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.7% |
| **pipeline** | 1000 | 5.4 ms | 6.0 ms | 6.6 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.1 ms | 82.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 6.4% |
| **pipeline** | 500 | 5.3 ms | 5.9 ms | 6.1 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.1% |
| reconstruct | 500 | 3.7 ms | 5.4 ms | 6.4 ms | 84.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 8.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 6.6% |
| **pipeline** | 500 | 4.5 ms | 6.6 ms | 7.8 ms | 100% |

Pipeline p50 4.5 ms of end-to-end p50 700.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 695.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:00:29Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 6.2 ms | 9.8 ms | 1.5 ms | 13.9 ms | 0 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 5.3 ms | 6.0 ms | 9.1 ms | 1.5 ms | 13.9 ms | 0 | 0 | 4.3 ms |
| 1 | basyx | 500 | 5.6 ms | 6.0 ms | 9.2 ms | 0.0 ms | 12.4 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 5.3 ms | 6.0 ms | 9.2 ms | 0.0 ms | 12.4 ms | 0 | 0 | 4.0 ms |
| 10 | basyx | 131 | -207.9 ms | -34.0 ms | -17.4 ms | -260.8 ms | -14.6 ms | 131 | 369 | 201.8 ms |
| 10 | adapter | 500 | 701.7 ms | 1247.5 ms | 1301.3 ms | 7.3 ms | 1316.1 ms | 0 | 0 | 201.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 1.4% |
| reconstruct | 1000 | 4.3 ms | 5.0 ms | 5.1 ms | 82.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 9.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 6.4% |
| **pipeline** | 1000 | 5.3 ms | 5.9 ms | 6.1 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.3 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 4.3 ms | 5.0 ms | 5.1 ms | 82.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 6.2% |
| **pipeline** | 500 | 5.3 ms | 5.8 ms | 6.1 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.1% |
| reconstruct | 500 | 3.7 ms | 5.5 ms | 6.1 ms | 84.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 8.3% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 6.6% |
| **pipeline** | 500 | 4.4 ms | 6.5 ms | 7.4 ms | 100% |

Pipeline p50 4.4 ms of end-to-end p50 701.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 697.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:01:51Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0111% | 1/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 6.3 ms | 9.7 ms | -7.4 ms | 10.8 ms | 1 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 5.4 ms | 6.2 ms | 9.6 ms | -7.9 ms | 10.8 ms | 2 | 0 | 4.0 ms |
| 1 | basyx | 500 | 5.6 ms | 6.1 ms | 9.0 ms | 2.1 ms | 11.6 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 5.4 ms | 6.0 ms | 8.9 ms | 1.5 ms | 11.1 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 135 | -234.4 ms | -23.5 ms | -11.4 ms | -293.2 ms | 5.8 ms | 134 | 365 | 233.8 ms |
| 10 | adapter | 500 | 664.5 ms | 1194.0 ms | 1240.6 ms | 4.8 ms | 1255.0 ms | 0 | 0 | 233.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.2 ms | 0.2 ms | 1.4% |
| reconstruct | 1000 | 4.4 ms | 5.0 ms | 5.3 ms | 81.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 10.1% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.6% |
| **pipeline** | 1000 | 5.4 ms | 6.0 ms | 6.3 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 4.4 ms | 5.0 ms | 5.2 ms | 82.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 9.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 6.5% |
| **pipeline** | 500 | 5.3 ms | 5.9 ms | 6.2 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.0% |
| reconstruct | 500 | 3.6 ms | 5.4 ms | 6.3 ms | 84.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 8.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 6.3% |
| **pipeline** | 500 | 4.3 ms | 6.5 ms | 7.3 ms | 100% |

Pipeline p50 4.3 ms of end-to-end p50 664.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 660.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:03:13Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0096% | 1/10440 | 355 | 355 | 0/145 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 7.4 ms | 9.9 ms | 1.5 ms | 14.9 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 5.4 ms | 7.1 ms | 9.7 ms | 1.5 ms | 13.4 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 5.6 ms | 7.1 ms | 10.0 ms | 1.5 ms | 13.3 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 500 | 5.4 ms | 7.1 ms | 10.0 ms | 1.5 ms | 11.5 ms | 0 | 0 | 4.1 ms |
| 10 | basyx | 145 | -232.0 ms | -30.6 ms | -19.6 ms | -384.0 ms | -7.5 ms | 145 | 355 | 241.4 ms |
| 10 | adapter | 500 | 756.4 ms | 1291.4 ms | 1343.5 ms | 5.8 ms | 1354.5 ms | 0 | 0 | 241.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 1000 | 4.4 ms | 5.0 ms | 5.3 ms | 82.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 9.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 6.4% |
| **pipeline** | 1000 | 5.3 ms | 5.9 ms | 6.3 ms | 100% |

Pipeline p50 5.3 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 4.4 ms | 5.0 ms | 5.2 ms | 82.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 9.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 6.3% |
| **pipeline** | 500 | 5.4 ms | 5.9 ms | 6.1 ms | 100% |

Pipeline p50 5.4 ms of end-to-end p50 5.4 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.1% |
| reconstruct | 500 | 4.0 ms | 5.9 ms | 6.8 ms | 82.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 9.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 6.8% |
| **pipeline** | 500 | 5.0 ms | 7.0 ms | 8.0 ms | 100% |

Pipeline p50 5.0 ms of end-to-end p50 756.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 751.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

