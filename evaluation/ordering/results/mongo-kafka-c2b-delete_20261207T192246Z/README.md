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

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:22:46Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0184% | 2/10878 | 352 | 352 | 0/148 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0542% | 4/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.3418% | 30/8778 | 367 | 367 | 0/133 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 5.1 ms | 7.8 ms | 0.0 ms | 18.1 ms | 0 | 0 | 3.5 ms |
| 1 | adapter | 1000 | 1.1 ms | 3.0 ms | 6.9 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.5 ms |
| 1 | basyx | 500 | 0.9 ms | 3.8 ms | 6.8 ms | -2.8 ms | 13.8 ms | 3 | 0 | 3.5 ms |
| 1 | adapter | 500 | 0.9 ms | 2.7 ms | 6.3 ms | -5.5 ms | 7.7 ms | 3 | 0 | 3.5 ms |
| 2 | basyx | 276 | 0.9 ms | 3.2 ms | 11.6 ms | -6.4 ms | 16.0 ms | 74 | 224 | 4.3 ms |
| 2 | adapter | 500 | 1.1 ms | 3.6 ms | 7.2 ms | -0.5 ms | 17.1 ms | 2 | 0 | 4.3 ms |
| 5 | basyx | 120 | -0.8 ms | 1.9 ms | 24.0 ms | -5.2 ms | 46.2 ms | 85 | 380 | 5.8 ms |
| 5 | adapter | 500 | 1.8 ms | 6.2 ms | 33.4 ms | 0.0 ms | 53.7 ms | 0 | 0 | 5.8 ms |
| 10 | basyx | 148 | -3.3 ms | 0.0 ms | 19.6 ms | -10.4 ms | 20.3 ms | 139 | 352 | 7.1 ms |
| 10 | adapter | 500 | 3.6 ms | 7.1 ms | 8.1 ms | 0.0 ms | 8.6 ms | 0 | 0 | 7.1 ms |
| 20 | basyx | 122 | -5.6 ms | 17.6 ms | 32.2 ms | -13.4 ms | 47.0 ms | 107 | 378 | 9.0 ms |
| 20 | adapter | 500 | 99.6 ms | 289.3 ms | 292.6 ms | 0.5 ms | 294.0 ms | 0 | 0 | 9.0 ms |
| 50 | basyx | 133 | -6.7 ms | 61.9 ms | 63.8 ms | -20.2 ms | 67.8 ms | 109 | 367 | 11.2 ms |
| 50 | adapter | 500 | 22.3 ms | 35.1 ms | 37.6 ms | 1.0 ms | 39.6 ms | 0 | 0 | 11.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.8 ms | 1.2 ms | 1.6 ms | 56.7% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 35.5% |
| **pipeline** | 1000 | 1.4 ms | 2.2 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 55.0% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 35.6% |
| **pipeline** | 500 | 1.1 ms | 1.4 ms | 3.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.0 ms | 1.5 ms | 2.7 ms | 17.1% |
| publish | 500 | 0.6 ms | 0.9 ms | 2.4 ms | 44.1% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 31.8% |
| **pipeline** | 500 | 1.4 ms | 2.7 ms | 5.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.4% |
| handoff | 500 | 0.7 ms | 1.4 ms | 3.3 ms | 30.5% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 34.3% |
| store | 500 | 0.4 ms | 0.7 ms | 1.7 ms | 28.3% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 9.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 5.3% |
| handoff | 500 | 0.8 ms | 1.4 ms | 1.8 ms | 35.6% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 30.6% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 27.2% |
| **pipeline** | 500 | 1.8 ms | 2.7 ms | 4.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 3.6 ms — the decomposition accounts for about 50% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 4.6% |
| handoff | 500 | 0.8 ms | 1.6 ms | 9.9 ms | 43.3% |
| publish | 500 | 0.5 ms | 1.0 ms | 2.9 ms | 26.9% |
| store | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 24.1% |
| **pipeline** | 500 | 1.9 ms | 3.8 ms | 51.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 99.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 97.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.6% |
| handoff | 500 | 0.5 ms | 1.6 ms | 2.2 ms | 41.5% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.3 ms | 26.8% |
| store | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 24.9% |
| **pipeline** | 500 | 1.1 ms | 3.4 ms | 4.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 22.3 ms — the decomposition accounts for about 5% of the measured latency; the remaining 21.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:25:07Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/41041 | 213 | 213 | 0/287 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0658% | 3/4560 | 404 | 404 | 0/96 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1032% | 7/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.3 ms | 5.2 ms | -3.2 ms | 10.4 ms | 7 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 1.9 ms | 5.0 ms | -2.0 ms | 10.4 ms | 6 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 2.8 ms | 5.0 ms | -1.2 ms | 6.3 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.5 ms | 2.0 ms | 5.0 ms | -1.2 ms | 6.3 ms | 1 | 0 | 3.6 ms |
| 2 | basyx | 287 | -0.7 ms | 0.6 ms | 3.3 ms | -6.0 ms | 4.9 ms | 198 | 213 | 4.1 ms |
| 2 | adapter | 500 | 0.5 ms | 2.0 ms | 4.2 ms | -1.0 ms | 8.5 ms | 1 | 0 | 4.1 ms |
| 5 | basyx | 136 | -1.4 ms | 0.0 ms | 0.5 ms | -6.3 ms | 2.0 ms | 127 | 364 | 5.4 ms |
| 5 | adapter | 500 | 1.2 ms | 3.8 ms | 5.6 ms | -1.0 ms | 8.4 ms | 3 | 0 | 5.4 ms |
| 10 | basyx | 127 | -3.8 ms | -0.7 ms | 13.5 ms | -15.9 ms | 13.8 ms | 123 | 373 | 7.1 ms |
| 10 | adapter | 500 | 3.7 ms | 8.4 ms | 9.9 ms | 0.0 ms | 11.7 ms | 0 | 0 | 7.1 ms |
| 20 | basyx | 96 | -7.4 ms | -1.1 ms | 0.0 ms | -12.2 ms | 0.0 ms | 95 | 404 | 7.9 ms |
| 20 | adapter | 500 | 81.5 ms | 122.7 ms | 125.2 ms | 0.5 ms | 127.9 ms | 0 | 0 | 7.9 ms |
| 50 | basyx | 117 | -8.8 ms | -2.1 ms | -1.0 ms | -28.3 ms | 31.9 ms | 116 | 383 | 10.6 ms |
| 50 | adapter | 500 | 134.2 ms | 184.9 ms | 195.7 ms | 0.5 ms | 198.0 ms | 0 | 0 | 10.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 9.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 52.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 35.5% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.5 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 52.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 35.8% |
| **pipeline** | 500 | 0.8 ms | 1.0 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.4% |
| handoff | 500 | 0.0 ms | 0.8 ms | 0.9 ms | 7.5% |
| publish | 500 | 0.4 ms | 0.5 ms | 2.3 ms | 47.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 34.2% |
| **pipeline** | 500 | 0.8 ms | 1.5 ms | 2.7 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 28.4% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 34.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 29.4% |
| **pipeline** | 500 | 1.3 ms | 1.9 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.7 ms | 1.3 ms | 2.0 ms | 36.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.7 ms | 30.1% |
| store | 500 | 0.4 ms | 0.7 ms | 1.2 ms | 26.6% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 4.4 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 3.7 ms — the decomposition accounts for about 43% of the measured latency; the remaining 2.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.2% |
| handoff | 500 | 0.7 ms | 1.1 ms | 2.0 ms | 42.5% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.6 ms | 26.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 24.3% |
| **pipeline** | 500 | 1.6 ms | 2.4 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 81.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 80.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.3% |
| handoff | 500 | 0.5 ms | 1.3 ms | 2.0 ms | 42.8% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.4 ms | 26.5% |
| store | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 24.2% |
| **pipeline** | 500 | 1.2 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 134.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 133.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:27:25Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/42486 | 208 | 208 | 0/292 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/3486 | 416 | 416 | 0/84 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0842% | 4/4753 | 402 | 402 | 0/98 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.6 ms | 5.1 ms | -1.3 ms | 9.1 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 1.2 ms | 4.8 ms | -1.3 ms | 8.5 ms | 3 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 1.9 ms | 4.5 ms | -1.4 ms | 6.2 ms | 2 | 0 | 3.9 ms |
| 1 | adapter | 500 | 0.5 ms | 1.5 ms | 4.4 ms | -1.4 ms | 6.2 ms | 2 | 0 | 3.9 ms |
| 2 | basyx | 292 | -0.6 ms | 0.8 ms | 6.1 ms | -7.2 ms | 11.0 ms | 159 | 208 | 4.2 ms |
| 2 | adapter | 500 | 0.5 ms | 2.6 ms | 6.6 ms | -4.0 ms | 11.6 ms | 4 | 0 | 4.2 ms |
| 5 | basyx | 144 | -1.7 ms | -0.5 ms | 0.5 ms | -15.1 ms | 1.2 ms | 139 | 356 | 5.7 ms |
| 5 | adapter | 500 | 1.2 ms | 73.8 ms | 100.4 ms | 0.0 ms | 112.0 ms | 0 | 0 | 5.7 ms |
| 10 | basyx | 121 | -3.6 ms | -1.2 ms | -0.6 ms | -9.4 ms | 0.5 ms | 120 | 379 | 6.2 ms |
| 10 | adapter | 500 | 2.6 ms | 5.1 ms | 6.0 ms | 0.0 ms | 6.7 ms | 0 | 0 | 6.2 ms |
| 20 | basyx | 84 | -6.1 ms | -1.6 ms | 0.5 ms | -11.8 ms | 0.5 ms | 83 | 416 | 7.4 ms |
| 20 | adapter | 500 | 58.5 ms | 96.3 ms | 97.3 ms | 0.5 ms | 97.7 ms | 0 | 0 | 7.4 ms |
| 50 | basyx | 98 | -8.7 ms | -3.7 ms | -1.1 ms | -27.5 ms | -1.1 ms | 98 | 402 | 10.1 ms |
| 50 | adapter | 500 | 121.7 ms | 152.6 ms | 155.5 ms | 1.0 ms | 157.5 ms | 0 | 0 | 10.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 9.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 50.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.8 ms | 37.7% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 2.8 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 50.7% |
| store | 500 | 0.3 ms | 0.4 ms | 1.3 ms | 38.0% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 2.0 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.2% |
| handoff | 500 | 0.0 ms | 0.8 ms | 0.9 ms | 13.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 43.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 33.3% |
| **pipeline** | 500 | 0.8 ms | 1.4 ms | 2.6 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.4% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 28.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 34.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 29.2% |
| **pipeline** | 500 | 1.2 ms | 1.7 ms | 2.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 35.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 30.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.2% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 48% of the measured latency; the remaining 1.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.3% |
| handoff | 500 | 0.5 ms | 1.0 ms | 2.2 ms | 42.4% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.7 ms | 26.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 24.3% |
| **pipeline** | 500 | 1.4 ms | 2.3 ms | 4.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 58.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 57.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 6.0% |
| handoff | 500 | 0.4 ms | 1.2 ms | 1.6 ms | 42.2% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 26.3% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 24.3% |
| **pipeline** | 500 | 0.9 ms | 2.4 ms | 3.3 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 121.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 120.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:29:41Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/40470 | 215 | 215 | 0/285 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0316% | 1/3160 | 420 | 420 | 0/80 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0621% | 4/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.2 ms | 4.7 ms | -5.1 ms | 10.9 ms | 3 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 1.1 ms | 4.7 ms | -3.0 ms | 10.9 ms | 1 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 4.2 ms | -2.6 ms | 6.1 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 1.0 ms | 4.2 ms | -1.8 ms | 6.1 ms | 2 | 0 | 3.8 ms |
| 2 | basyx | 285 | -0.5 ms | 0.7 ms | 1.6 ms | -5.2 ms | 5.3 ms | 147 | 215 | 4.2 ms |
| 2 | adapter | 500 | 0.5 ms | 1.5 ms | 3.1 ms | -3.2 ms | 5.8 ms | 1 | 0 | 4.2 ms |
| 5 | basyx | 135 | -1.3 ms | 0.0 ms | 1.2 ms | -6.5 ms | 1.9 ms | 124 | 365 | 5.5 ms |
| 5 | adapter | 500 | 1.1 ms | 3.2 ms | 5.2 ms | -1.7 ms | 7.9 ms | 4 | 0 | 5.5 ms |
| 10 | basyx | 116 | -4.0 ms | -1.0 ms | -0.5 ms | -12.7 ms | 0.5 ms | 115 | 384 | 6.6 ms |
| 10 | adapter | 500 | 2.6 ms | 5.4 ms | 5.9 ms | 0.0 ms | 8.9 ms | 0 | 0 | 6.6 ms |
| 20 | basyx | 80 | -5.2 ms | -2.3 ms | 1.2 ms | -11.5 ms | 1.2 ms | 78 | 420 | 6.9 ms |
| 20 | adapter | 500 | 66.2 ms | 185.9 ms | 197.6 ms | 0.5 ms | 198.3 ms | 0 | 0 | 6.9 ms |
| 50 | basyx | 114 | -7.9 ms | -3.3 ms | -0.5 ms | -21.7 ms | 0.6 ms | 113 | 386 | 9.4 ms |
| 50 | adapter | 500 | 131.8 ms | 156.1 ms | 158.4 ms | 0.5 ms | 159.8 ms | 0 | 0 | 9.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 50.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 38.0% |
| **pipeline** | 1000 | 0.8 ms | 1.0 ms | 2.1 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 1.0 ms | 50.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 38.2% |
| **pipeline** | 500 | 0.8 ms | 1.0 ms | 2.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.8% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.0 ms | 14.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 42.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 33.8% |
| **pipeline** | 500 | 0.8 ms | 1.5 ms | 2.0 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.4% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 28.5% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 34.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 29.1% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 3.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 35.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.5 ms | 30.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.1% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 3.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 48% of the measured latency; the remaining 1.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.8 ms | 42.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.0 ms | 26.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 24.4% |
| **pipeline** | 500 | 1.3 ms | 2.0 ms | 3.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 66.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 64.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.8% |
| handoff | 500 | 0.4 ms | 1.1 ms | 2.0 ms | 42.2% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.5 ms | 26.5% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 24.3% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 131.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 130.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:31:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/46056 | 196 | 196 | 0/304 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0123% | 1/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/3081 | 421 | 421 | 0/79 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0984% | 8/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.7 ms | 6.0 ms | -1.6 ms | 8.9 ms | 5 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 0.5 ms | 2.6 ms | 6.0 ms | -2.4 ms | 8.9 ms | 7 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 1.9 ms | 4.4 ms | 0.0 ms | 6.1 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 1.5 ms | 4.0 ms | 0.0 ms | 5.6 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 304 | -0.9 ms | 0.6 ms | 1.3 ms | -5.1 ms | 3.9 ms | 225 | 196 | 4.1 ms |
| 2 | adapter | 500 | 0.5 ms | 2.9 ms | 5.4 ms | -1.9 ms | 7.0 ms | 3 | 0 | 4.1 ms |
| 5 | basyx | 142 | -1.8 ms | -0.5 ms | 1.0 ms | -8.4 ms | 1.5 ms | 137 | 358 | 5.8 ms |
| 5 | adapter | 500 | 1.1 ms | 3.1 ms | 5.6 ms | 0.0 ms | 7.2 ms | 0 | 0 | 5.8 ms |
| 10 | basyx | 128 | -3.9 ms | -1.1 ms | -0.5 ms | -11.5 ms | 3.4 ms | 127 | 372 | 6.3 ms |
| 10 | adapter | 500 | 2.7 ms | 5.8 ms | 7.1 ms | -1.6 ms | 8.6 ms | 2 | 0 | 6.3 ms |
| 20 | basyx | 79 | -6.2 ms | -2.9 ms | -0.6 ms | -11.2 ms | -0.6 ms | 79 | 421 | 7.4 ms |
| 20 | adapter | 500 | 82.8 ms | 107.1 ms | 109.8 ms | 1.4 ms | 110.7 ms | 0 | 0 | 7.4 ms |
| 50 | basyx | 128 | -8.1 ms | -3.7 ms | 5.7 ms | -16.3 ms | 5.7 ms | 126 | 372 | 9.9 ms |
| 50 | adapter | 500 | 151.8 ms | 183.9 ms | 188.3 ms | 2.1 ms | 189.2 ms | 0 | 0 | 9.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 9.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.8 ms | 50.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 37.7% |
| **pipeline** | 1000 | 0.7 ms | 1.0 ms | 1.7 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 50.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 37.7% |
| **pipeline** | 500 | 0.7 ms | 1.0 ms | 1.2 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 8.8% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.0 ms | 7.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 46.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 35.2% |
| **pipeline** | 500 | 0.7 ms | 1.4 ms | 3.0 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.3% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 28.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 33.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 29.7% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.9% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 35.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 29.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 27.6% |
| **pipeline** | 500 | 1.2 ms | 2.1 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 47% of the measured latency; the remaining 1.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.2% |
| handoff | 500 | 0.6 ms | 1.1 ms | 1.7 ms | 42.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 26.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 24.5% |
| **pipeline** | 500 | 1.4 ms | 2.2 ms | 3.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 82.8 ms — the decomposition accounts for about 2% of the measured latency; the remaining 81.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.4 ms | 1.2 ms | 1.8 ms | 42.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 26.1% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 24.4% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 4.2 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 151.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 150.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

