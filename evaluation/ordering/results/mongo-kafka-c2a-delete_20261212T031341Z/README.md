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

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T03:13:41Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37128 | 227 | 227 | 0/273 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/14196 | 331 | 331 | 0/169 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0280% | 2/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/325 | 474 | 474 | 0/26 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1228% | 13/10585 | 354 | 354 | 0/146 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 486 | 0.0000% | 0/55 | 489 | 475 | 0/11 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.1 ms | 12.6 ms | 14.7 ms | 0.9 ms | 23.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.2 ms | 6.9 ms | 8.7 ms | 0.0 ms | 16.0 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.6 ms | 11.2 ms | 12.6 ms | 0.0 ms | 14.3 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.0 ms | 5.7 ms | 7.9 ms | 0.0 ms | 9.4 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 252 | 6.5 ms | 8.0 ms | 11.9 ms | 2.1 ms | 12.9 ms | 0 | 248 | 4.2 ms |
| 2 | adapter | 273 | 1.0 ms | 1.6 ms | 5.1 ms | 0.0 ms | 7.6 ms | 0 | 227 | 4.2 ms |
| 5 | basyx | 109 | 4.4 ms | 5.7 ms | 30.7 ms | 0.0 ms | 45.9 ms | 0 | 391 | 5.5 ms |
| 5 | adapter | 215 | 1.1 ms | 45.9 ms | 98.7 ms | 0.0 ms | 111.6 ms | 0 | 285 | 5.5 ms |
| 10 | basyx | 128 | 2.5 ms | 31.3 ms | 68.9 ms | -10.6 ms | 68.9 ms | 28 | 372 | 6.2 ms |
| 10 | adapter | 169 | 1.6 ms | 32.6 ms | 65.6 ms | 0.0 ms | 70.9 ms | 0 | 331 | 6.2 ms |
| 20 | basyx | 120 | -2.1 ms | 17.9 ms | 31.7 ms | -8.7 ms | 31.7 ms | 70 | 380 | 8.1 ms |
| 20 | adapter | 26 | 3.8 ms | 77.5 ms | 110.8 ms | -1.0 ms | 110.8 ms | 1 | 474 | 8.1 ms |
| 50 | basyx | 146 | -4.0 ms | 4.1 ms | 46.2 ms | -13.0 ms | 46.2 ms | 123 | 354 | 9.5 ms |
| 50 | adapter | 11 | 5.3 ms | 53.6 ms | 53.6 ms | 1.1 ms | 53.6 ms | 0 | 489 | 9.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.6 ms | 56.0% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.4 ms | 36.0% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 3.1 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 54.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 35.6% |
| **pipeline** | 500 | 1.2 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 5.0% |
| handoff | 500 | 0.0 ms | 1.4 ms | 1.5 ms | 28.5% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 38.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 26.4% |
| **pipeline** | 500 | 1.4 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.7% |
| handoff | 500 | 0.5 ms | 1.3 ms | 1.7 ms | 30.9% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 34.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 27.7% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 7.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.7 ms | 1.5 ms | 1.9 ms | 33.5% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 32.3% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 27.2% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 52.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 4.9% |
| handoff | 500 | 0.7 ms | 1.4 ms | 2.6 ms | 42.1% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 26.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 25.0% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 25.4 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 3.8 ms — the decomposition accounts for about 46% of the measured latency; the remaining 2.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 4.0% |
| reconstruct | 486 | 0.1 ms | 0.1 ms | 0.2 ms | 5.3% |
| handoff | 486 | 0.5 ms | 1.3 ms | 1.8 ms | 41.2% |
| publish | 486 | 0.3 ms | 0.8 ms | 1.1 ms | 25.6% |
| store | 486 | 0.3 ms | 0.7 ms | 1.1 ms | 23.9% |
| **pipeline** | 500 | 1.1 ms | 2.8 ms | 3.6 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 5.3 ms — the decomposition accounts for about 21% of the measured latency; the remaining 4.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T03:16:13Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31375 | 249 | 249 | 0/251 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36856 | 228 | 228 | 0/272 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/4950 | 400 | 400 | 0/100 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0131% | 1/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/630 | 464 | 464 | 0/36 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1474% | 9/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21 | 493 | 493 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.3 ms | 10.2 ms | 12.9 ms | 0.0 ms | 17.1 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 0.8 ms | 5.0 ms | 7.4 ms | 0.0 ms | 11.5 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.2 ms | 9.9 ms | 12.8 ms | 0.0 ms | 16.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 5.0 ms | 7.4 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 251 | 6.0 ms | 6.8 ms | 12.0 ms | 1.2 ms | 12.8 ms | 0 | 249 | 4.3 ms |
| 2 | adapter | 272 | 0.5 ms | 1.3 ms | 6.7 ms | 0.0 ms | 7.6 ms | 0 | 228 | 4.3 ms |
| 5 | basyx | 109 | 4.2 ms | 5.0 ms | 9.1 ms | -2.0 ms | 11.6 ms | 1 | 391 | 5.3 ms |
| 5 | adapter | 213 | 0.7 ms | 1.6 ms | 2.3 ms | 0.0 ms | 5.6 ms | 0 | 287 | 5.3 ms |
| 10 | basyx | 100 | 1.1 ms | 4.4 ms | 6.7 ms | -6.5 ms | 9.6 ms | 14 | 400 | 6.0 ms |
| 10 | adapter | 150 | 0.9 ms | 3.3 ms | 4.2 ms | 0.0 ms | 4.3 ms | 0 | 350 | 6.0 ms |
| 20 | basyx | 124 | -2.1 ms | 2.8 ms | 4.5 ms | -7.3 ms | 5.0 ms | 79 | 376 | 7.4 ms |
| 20 | adapter | 36 | 2.9 ms | 15.0 ms | 18.1 ms | 0.5 ms | 18.1 ms | 0 | 464 | 7.4 ms |
| 50 | basyx | 111 | -4.6 ms | 24.9 ms | 24.9 ms | -13.1 ms | 28.4 ms | 83 | 389 | 9.2 ms |
| 50 | adapter | 7 | 8.0 ms | 122.1 ms | 122.1 ms | 1.4 ms | 122.1 ms | 0 | 493 | 9.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 52.2% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.5 ms | 35.9% |
| **pipeline** | 1000 | 0.9 ms | 1.2 ms | 1.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 51.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 35.5% |
| **pipeline** | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.7% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.1 ms | 26.8% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 37.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.5% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.6% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 29.7% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.2% |
| **pipeline** | 500 | 1.0 ms | 1.7 ms | 2.0 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 33.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 31.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.7% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 2.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 5.1% |
| handoff | 500 | 0.6 ms | 1.1 ms | 1.3 ms | 41.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 26.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 25.7% |
| **pipeline** | 500 | 1.3 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 46% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.6% |
| handoff | 500 | 0.5 ms | 1.2 ms | 1.6 ms | 42.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 26.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 24.5% |
| **pipeline** | 500 | 1.1 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 8.0 ms — the decomposition accounts for about 13% of the measured latency; the remaining 7.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T03:18:40Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31375 | 249 | 249 | 0/251 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36046 | 231 | 231 | 0/269 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21528 | 292 | 292 | 0/208 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/13861 | 333 | 333 | 0/167 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0206% | 1/4851 | 401 | 401 | 0/99 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/528 | 467 | 467 | 0/33 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1068% | 7/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 276 | 0.0000% | 0/15 | 494 | 270 | 0/6 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 10.1 ms | 12.1 ms | 0.0 ms | 14.4 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 4.8 ms | 6.5 ms | -5.2 ms | 9.3 ms | 1 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 10.1 ms | 11.9 ms | 0.5 ms | 14.6 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 5.2 ms | 7.4 ms | 0.0 ms | 10.6 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 251 | 5.8 ms | 6.5 ms | 11.1 ms | 0.5 ms | 11.5 ms | 0 | 249 | 4.3 ms |
| 2 | adapter | 269 | 0.5 ms | 1.2 ms | 6.1 ms | 0.0 ms | 6.5 ms | 0 | 231 | 4.3 ms |
| 5 | basyx | 107 | 3.9 ms | 4.9 ms | 5.2 ms | -1.6 ms | 5.9 ms | 2 | 393 | 5.5 ms |
| 5 | adapter | 208 | 0.5 ms | 1.2 ms | 1.8 ms | 0.0 ms | 6.4 ms | 0 | 292 | 5.5 ms |
| 10 | basyx | 126 | 0.5 ms | 4.7 ms | 5.9 ms | -7.5 ms | 6.1 ms | 34 | 374 | 5.7 ms |
| 10 | adapter | 167 | 0.9 ms | 2.5 ms | 3.6 ms | 0.0 ms | 3.6 ms | 0 | 333 | 5.7 ms |
| 20 | basyx | 99 | -2.1 ms | 4.0 ms | 7.4 ms | -9.3 ms | 7.4 ms | 64 | 401 | 7.2 ms |
| 20 | adapter | 33 | 3.1 ms | 10.2 ms | 11.0 ms | 0.5 ms | 11.0 ms | 0 | 467 | 7.2 ms |
| 50 | basyx | 115 | -4.3 ms | 1.1 ms | 2.6 ms | -8.6 ms | 2.7 ms | 101 | 385 | 8.7 ms |
| 50 | adapter | 6 | 3.1 ms | 81.7 ms | 81.7 ms | 0.6 ms | 81.7 ms | 0 | 494 | 8.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 51.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 36.5% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 51.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 37.0% |
| **pipeline** | 500 | 0.9 ms | 1.1 ms | 1.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.7% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.0 ms | 26.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 37.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 27.9% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 29.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.5% |
| store | 500 | 0.3 ms | 0.3 ms | 0.5 ms | 28.2% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 32.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 32.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 27.9% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.3% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 41.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 26.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 25.4% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 41% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 45.5% |
| reconstruct | 276 | 0.1 ms | 0.1 ms | 0.2 ms | 2.9% |
| handoff | 276 | 0.5 ms | 1.2 ms | 1.5 ms | 23.5% |
| publish | 276 | 0.3 ms | 0.8 ms | 1.0 ms | 14.7% |
| store | 276 | 0.3 ms | 0.6 ms | 0.8 ms | 13.4% |
| **pipeline** | 500 | 0.9 ms | 2.2 ms | 2.7 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 28% of the measured latency; the remaining 2.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T03:21:07Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36315 | 230 | 230 | 0/270 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/13695 | 334 | 334 | 0/166 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0369% | 3/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/1953 | 437 | 437 | 0/63 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2215% | 7/3160 | 420 | 420 | 0/80 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 415 | 0.0000% | 0/21 | 493 | 408 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.8 ms | 10.5 ms | 11.8 ms | 0.0 ms | 13.1 ms | 0 | 0 | 3.5 ms |
| 1 | adapter | 1000 | 0.6 ms | 5.6 ms | 7.4 ms | 0.0 ms | 11.3 ms | 0 | 0 | 3.5 ms |
| 1 | basyx | 500 | 5.8 ms | 10.5 ms | 11.8 ms | 0.5 ms | 15.6 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.6 ms | 5.7 ms | 7.1 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 252 | 5.9 ms | 6.2 ms | 10.7 ms | 1.0 ms | 11.0 ms | 0 | 248 | 4.2 ms |
| 2 | adapter | 270 | 0.5 ms | 1.2 ms | 5.3 ms | 0.0 ms | 6.0 ms | 0 | 230 | 4.2 ms |
| 5 | basyx | 111 | 3.6 ms | 4.8 ms | 6.1 ms | -3.1 ms | 9.6 ms | 3 | 389 | 5.3 ms |
| 5 | adapter | 213 | 0.5 ms | 1.2 ms | 2.2 ms | 0.0 ms | 2.9 ms | 0 | 287 | 5.3 ms |
| 10 | basyx | 118 | 0.6 ms | 5.0 ms | 5.8 ms | -7.2 ms | 6.6 ms | 24 | 382 | 5.8 ms |
| 10 | adapter | 166 | 0.9 ms | 2.9 ms | 4.3 ms | 0.0 ms | 6.7 ms | 0 | 334 | 5.8 ms |
| 20 | basyx | 128 | -2.4 ms | 3.8 ms | 4.7 ms | -7.0 ms | 5.0 ms | 95 | 372 | 7.0 ms |
| 20 | adapter | 63 | 2.1 ms | 4.3 ms | 4.7 ms | 0.5 ms | 4.7 ms | 0 | 437 | 7.0 ms |
| 50 | basyx | 80 | -3.9 ms | 1.8 ms | 5.5 ms | -12.3 ms | 5.5 ms | 70 | 420 | 8.6 ms |
| 50 | adapter | 7 | 11.1 ms | 120.0 ms | 120.0 ms | 1.0 ms | 120.0 ms | 0 | 493 | 8.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 49.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 37.5% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 50.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 37.5% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.0% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.1 ms | 26.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 36.6% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 28.2% |
| **pipeline** | 500 | 0.9 ms | 1.4 ms | 1.9 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 29.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.3% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.4% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 32.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 31.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 28.0% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 1.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 38.7% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 27.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 26.6% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 59% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 18.1% |
| reconstruct | 415 | 0.1 ms | 0.1 ms | 0.3 ms | 5.0% |
| handoff | 415 | 0.4 ms | 1.1 ms | 1.4 ms | 34.9% |
| publish | 415 | 0.3 ms | 0.6 ms | 1.0 ms | 21.7% |
| store | 415 | 0.2 ms | 0.6 ms | 0.8 ms | 20.4% |
| **pipeline** | 500 | 0.9 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 11.1 ms — the decomposition accounts for about 8% of the measured latency; the remaining 10.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T03:23:33Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31125 | 250 | 250 | 0/250 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/35245 | 234 | 234 | 0/266 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5995 | 390 | 390 | 0/110 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0104% | 1/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/14878 | 327 | 327 | 0/173 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0158% | 1/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/595 | 465 | 465 | 0/35 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1159% | 8/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 264 | 0.0000% | 0/6 | 496 | 260 | 0/4 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.5 ms | 11.8 ms | 0.0 ms | 14.8 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 4.5 ms | 6.8 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.0 ms | 9.9 ms | 11.5 ms | 1.0 ms | 17.1 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 4.6 ms | 6.2 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 250 | 5.9 ms | 6.3 ms | 9.9 ms | 1.6 ms | 12.1 ms | 0 | 250 | 4.4 ms |
| 2 | adapter | 266 | 0.5 ms | 1.1 ms | 4.0 ms | 0.0 ms | 6.6 ms | 0 | 234 | 4.4 ms |
| 5 | basyx | 110 | 3.7 ms | 4.8 ms | 4.9 ms | 0.0 ms | 4.9 ms | 0 | 390 | 5.3 ms |
| 5 | adapter | 209 | 0.5 ms | 48.3 ms | 96.8 ms | 0.0 ms | 107.5 ms | 0 | 291 | 5.3 ms |
| 10 | basyx | 139 | 0.6 ms | 4.8 ms | 5.9 ms | -5.4 ms | 9.0 ms | 29 | 361 | 5.7 ms |
| 10 | adapter | 173 | 0.9 ms | 2.7 ms | 3.8 ms | 0.0 ms | 5.2 ms | 0 | 327 | 5.7 ms |
| 20 | basyx | 113 | -2.3 ms | 3.3 ms | 4.4 ms | -7.6 ms | 6.2 ms | 76 | 387 | 6.9 ms |
| 20 | adapter | 35 | 2.8 ms | 7.0 ms | 12.1 ms | 0.0 ms | 12.1 ms | 0 | 465 | 6.9 ms |
| 50 | basyx | 118 | -4.2 ms | 1.0 ms | 2.1 ms | -14.3 ms | 2.8 ms | 105 | 382 | 9.3 ms |
| 50 | adapter | 4 | 0.9 ms | 6.0 ms | 6.0 ms | 0.8 ms | 6.0 ms | 0 | 496 | 9.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 50.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 36.4% |
| **pipeline** | 1000 | 0.8 ms | 1.0 ms | 1.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 51.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 36.4% |
| **pipeline** | 500 | 0.8 ms | 1.0 ms | 1.4 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.0 ms | 26.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 36.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 28.3% |
| **pipeline** | 500 | 0.9 ms | 1.4 ms | 1.8 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.8 ms | 0.9 ms | 29.5% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 33.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 28.3% |
| **pipeline** | 500 | 0.9 ms | 1.5 ms | 1.8 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.5% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 32.0% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 32.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 27.8% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 5.4% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 41.1% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 27.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 25.2% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 42% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 47.8% |
| reconstruct | 264 | 0.1 ms | 0.1 ms | 0.2 ms | 2.8% |
| handoff | 264 | 0.6 ms | 1.3 ms | 1.7 ms | 22.6% |
| publish | 264 | 0.3 ms | 0.8 ms | 1.1 ms | 13.9% |
| store | 264 | 0.3 ms | 0.7 ms | 1.0 ms | 12.9% |
| **pipeline** | 500 | 0.9 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

