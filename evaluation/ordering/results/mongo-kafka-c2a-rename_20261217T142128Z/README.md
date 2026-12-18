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

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:21:28Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/39060 | 220 | 220 | 0/280 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/59340 | 155 | 155 | 0/345 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0042% | 1/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/25651 | 273 | 273 | 0/227 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1440% | 42/29161 | 258 | 258 | 0/242 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/190 | 480 | 480 | 0/20 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.4 ms | 7.8 ms | 9.4 ms | 4.6 ms | 20.9 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 1000 | 1.6 ms | 2.8 ms | 3.4 ms | 0.8 ms | 10.2 ms | 0 | 0 | 1.6 ms |
| 1 | basyx | 500 | 5.9 ms | 6.2 ms | 6.5 ms | 4.5 ms | 10.0 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 1.4 ms | 2.5 ms | 2.8 ms | 0.7 ms | 9.9 ms | 0 | 0 | 1.6 ms |
| 2 | basyx | 280 | 5.3 ms | 5.9 ms | 8.2 ms | 2.5 ms | 9.0 ms | 0 | 220 | 1.8 ms |
| 2 | adapter | 345 | 1.3 ms | 2.6 ms | 3.0 ms | -0.0 ms | 3.2 ms | 1 | 155 | 1.8 ms |
| 5 | basyx | 219 | 3.8 ms | 5.4 ms | 7.5 ms | 0.8 ms | 10.0 ms | 0 | 281 | 2.1 ms |
| 5 | adapter | 219 | 1.9 ms | 5.3 ms | 6.4 ms | -0.9 ms | 11.4 ms | 5 | 281 | 2.1 ms |
| 10 | basyx | 227 | 1.5 ms | 5.0 ms | 6.0 ms | -3.6 ms | 13.7 ms | 55 | 273 | 2.6 ms |
| 10 | adapter | 22 | 9.2 ms | 94.7 ms | 125.8 ms | -0.3 ms | 125.8 ms | 1 | 478 | 2.6 ms |
| 20 | basyx | 214 | -3.3 ms | 5.3 ms | 29.9 ms | -17.4 ms | 31.6 ms | 152 | 286 | 7.5 ms |
| 20 | adapter | 22 | 35.4 ms | 175.2 ms | 186.3 ms | 0.1 ms | 186.3 ms | 0 | 478 | 7.5 ms |
| 50 | basyx | 242 | -30.5 ms | 0.3 ms | 2.8 ms | -61.5 ms | 6.1 ms | 227 | 258 | 37.6 ms |
| 50 | adapter | 20 | 38.9 ms | 111.6 ms | 346.9 ms | -10.7 ms | 346.9 ms | 1 | 480 | 37.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.2 ms | 55.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 25.9% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 17.3% |
| **pipeline** | 1000 | 1.7 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 2.0 ms | 62.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.3 ms | 0.5 ms | 0.6 ms | 21.8% |
| store | 501 | 0.2 ms | 0.3 ms | 0.4 ms | 14.4% |
| **pipeline** | 501 | 1.5 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 68.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 17.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 13.0% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.4 ms | 68.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 16.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 12.7% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 75% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 68.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 1.3% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 16.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 12.7% |
| **pipeline** | 500 | 1.4 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 9.2 ms — the decomposition accounts for about 15% of the measured latency; the remaining 7.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 66.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.3% |
| publish | 500 | 0.2 ms | 0.9 ms | 1.5 ms | 17.1% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 13.3% |
| **pipeline** | 500 | 1.4 ms | 3.3 ms | 4.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 35.4 ms — the decomposition accounts for about 4% of the measured latency; the remaining 34.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.3 ms | 69.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.7% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.4 ms | 15.4% |
| store | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 11.9% |
| **pipeline** | 500 | 1.3 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 38.9 ms — the decomposition accounts for about 3% of the measured latency; the remaining 37.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:23:53Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33670 | 240 | 240 | 0/260 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/50086 | 183 | 183 | 0/317 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/19110 | 304 | 304 | 0/196 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/20910 | 295 | 295 | 0/205 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0056% | 1/17955 | 310 | 310 | 0/190 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/120 | 484 | 484 | 0/16 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0823% | 20/24310 | 279 | 279 | 0/221 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/378 | 472 | 472 | 0/28 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 5.9 ms | 6.3 ms | 4.4 ms | 10.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.6 ms | 3.1 ms | 0.8 ms | 6.9 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.8 ms | 5.0 ms | 14.7 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 3.0 ms | 0.9 ms | 6.7 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 260 | 5.1 ms | 5.4 ms | 6.5 ms | 3.5 ms | 11.2 ms | 0 | 240 | 1.7 ms |
| 2 | adapter | 317 | 1.2 ms | 2.5 ms | 3.0 ms | 0.0 ms | 3.6 ms | 0 | 183 | 1.7 ms |
| 5 | basyx | 198 | 3.7 ms | 4.7 ms | 5.1 ms | 1.7 ms | 5.1 ms | 0 | 302 | 2.3 ms |
| 5 | adapter | 196 | 1.9 ms | 5.2 ms | 6.2 ms | -1.0 ms | 6.3 ms | 15 | 304 | 2.3 ms |
| 10 | basyx | 205 | 1.7 ms | 5.0 ms | 13.4 ms | -1.6 ms | 16.6 ms | 16 | 295 | 2.8 ms |
| 10 | adapter | 22 | 18.5 ms | 113.6 ms | 123.4 ms | 0.1 ms | 123.4 ms | 0 | 478 | 2.8 ms |
| 20 | basyx | 190 | -28.6 ms | -4.0 ms | 1.7 ms | -42.2 ms | 2.1 ms | 187 | 310 | 33.3 ms |
| 20 | adapter | 16 | 33.6 ms | 140.2 ms | 140.2 ms | -6.1 ms | 140.2 ms | 4 | 484 | 33.3 ms |
| 50 | basyx | 221 | -88.1 ms | -19.4 ms | -5.8 ms | -106.3 ms | -3.8 ms | 221 | 279 | 94.1 ms |
| 50 | adapter | 28 | -18.1 ms | 64.6 ms | 93.0 ms | -79.6 ms | 93.0 ms | 18 | 472 | 94.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.2 ms | 68.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.1% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 12.0% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 501 | 0.9 ms | 1.9 ms | 2.2 ms | 71.0% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.5 ms | 16.6% |
| store | 501 | 0.2 ms | 0.2 ms | 0.3 ms | 10.8% |
| **pipeline** | 501 | 1.3 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 71.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 15.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 12.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.3 ms | 72.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 14.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 73% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.4 ms | 71.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 15.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 11.7% |
| **pipeline** | 500 | 1.3 ms | 2.8 ms | 3.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 18.5 ms — the decomposition accounts for about 7% of the measured latency; the remaining 17.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.2 ms | 71.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 14.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 12.1% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 33.6 ms — the decomposition accounts for about 4% of the measured latency; the remaining 32.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.1 ms | 71.2% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.6 ms | 1.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 14.6% |
| store | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 12.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.1 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:26:13Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32385 | 245 | 245 | 0/255 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/38226 | 223 | 223 | 0/277 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/17205 | 314 | 314 | 0/186 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/15931 | 321 | 321 | 0/179 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/21528 | 292 | 292 | 0/208 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/351 | 473 | 473 | 0/27 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19306 | 303 | 303 | 0/197 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/300 | 475 | 475 | 0/25 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0251% | 6/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/595 | 465 | 465 | 0/35 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.7 ms | 5.8 ms | 4.5 ms | 18.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.4 ms | 2.7 ms | 0.7 ms | 9.7 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.5 ms | 8.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.8 ms | 0.9 ms | 8.0 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 255 | 5.1 ms | 5.3 ms | 5.7 ms | 3.6 ms | 16.9 ms | 0 | 245 | 1.8 ms |
| 2 | adapter | 277 | 1.0 ms | 2.3 ms | 2.9 ms | 0.1 ms | 3.1 ms | 0 | 223 | 1.8 ms |
| 5 | basyx | 186 | 3.7 ms | 4.6 ms | 5.1 ms | 1.7 ms | 5.1 ms | 0 | 314 | 2.4 ms |
| 5 | adapter | 179 | 1.4 ms | 5.5 ms | 6.4 ms | -1.0 ms | 6.6 ms | 14 | 321 | 2.4 ms |
| 10 | basyx | 208 | 1.6 ms | 4.4 ms | 12.1 ms | -1.4 ms | 12.7 ms | 19 | 292 | 2.8 ms |
| 10 | adapter | 27 | 12.4 ms | 110.4 ms | 156.7 ms | 0.4 ms | 156.7 ms | 0 | 473 | 2.8 ms |
| 20 | basyx | 197 | -25.0 ms | -4.7 ms | 2.4 ms | -44.6 ms | 2.7 ms | 193 | 303 | 29.0 ms |
| 20 | adapter | 25 | 44.0 ms | 219.5 ms | 220.3 ms | -4.6 ms | 220.3 ms | 2 | 475 | 29.0 ms |
| 50 | basyx | 219 | -66.0 ms | -5.8 ms | 0.3 ms | -110.3 ms | 4.5 ms | 216 | 281 | 72.5 ms |
| 50 | adapter | 35 | 52.6 ms | 163.2 ms | 171.8 ms | -24.8 ms | 171.8 ms | 10 | 465 | 72.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 69.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.6% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.9% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 2.0 ms | 70.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.5 ms | 16.8% |
| store | 501 | 0.2 ms | 0.2 ms | 0.3 ms | 11.2% |
| **pipeline** | 501 | 1.3 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 71.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.7% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 74.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 13.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.3% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 72.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 12.4 ms — the decomposition accounts for about 10% of the measured latency; the remaining 11.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.1 ms | 74.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.1 ms | 13.5% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.8% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 3.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 44.0 ms — the decomposition accounts for about 3% of the measured latency; the remaining 42.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 71.0% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 1.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 12.0% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 52.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 51.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:28:33Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32640 | 244 | 244 | 0/256 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36856 | 228 | 228 | 0/272 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24976 | 276 | 276 | 0/224 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24310 | 279 | 279 | 0/221 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/351 | 473 | 473 | 0/27 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0043% | 1/23436 | 283 | 283 | 0/217 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/990 | 455 | 455 | 0/45 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0096% | 2/20910 | 295 | 295 | 0/205 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/496 | 468 | 468 | 0/32 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.7 ms | 4.5 ms | 7.4 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 2.9 ms | 0.8 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.7 ms | 5.8 ms | 4.4 ms | 16.7 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 3.0 ms | 0.8 ms | 16.7 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 256 | 5.1 ms | 5.2 ms | 5.6 ms | 3.6 ms | 9.2 ms | 0 | 244 | 1.8 ms |
| 2 | adapter | 272 | 1.0 ms | 2.1 ms | 2.7 ms | 0.1 ms | 2.8 ms | 0 | 228 | 1.8 ms |
| 5 | basyx | 224 | 3.6 ms | 4.7 ms | 6.1 ms | 1.3 ms | 10.0 ms | 0 | 276 | 2.3 ms |
| 5 | adapter | 209 | 1.7 ms | 4.9 ms | 5.3 ms | -1.2 ms | 5.8 ms | 17 | 291 | 2.3 ms |
| 10 | basyx | 221 | 1.5 ms | 5.0 ms | 9.4 ms | -3.5 ms | 10.1 ms | 36 | 279 | 2.8 ms |
| 10 | adapter | 27 | 17.4 ms | 98.4 ms | 134.1 ms | 0.5 ms | 134.1 ms | 0 | 473 | 2.8 ms |
| 20 | basyx | 217 | -26.3 ms | -3.1 ms | -1.2 ms | -45.4 ms | -0.5 ms | 217 | 283 | 29.4 ms |
| 20 | adapter | 45 | 65.9 ms | 262.4 ms | 274.5 ms | -8.5 ms | 274.5 ms | 8 | 455 | 29.4 ms |
| 50 | basyx | 205 | -65.3 ms | -12.7 ms | -3.5 ms | -92.5 ms | 3.1 ms | 203 | 295 | 72.9 ms |
| 50 | adapter | 32 | 72.2 ms | 173.0 ms | 181.5 ms | -4.9 ms | 181.5 ms | 2 | 468 | 72.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.1 ms | 70.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.0% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 1000 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 2.1 ms | 69.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.5 ms | 17.3% |
| store | 501 | 0.2 ms | 0.2 ms | 0.3 ms | 11.7% |
| **pipeline** | 501 | 1.3 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 73.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.0 ms | 73.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 14.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 74% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 75.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 13.3% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.2% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 2.6 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 17.4 ms — the decomposition accounts for about 6% of the measured latency; the remaining 16.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.0 ms | 74.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.5% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 13.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.9% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.7 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 65.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 64.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.0 ms | 75.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.7% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.9 ms | 13.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.2% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 72.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 71.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:30:54Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32131 | 246 | 246 | 0/254 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/35511 | 233 | 233 | 0/267 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24090 | 280 | 280 | 0/220 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/20301 | 298 | 298 | 0/202 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/231 | 478 | 478 | 0/22 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18145 | 309 | 309 | 0/191 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0304% | 7/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/120 | 484 | 484 | 0/16 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.7 ms | 4.4 ms | 18.1 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 2.8 ms | 0.8 ms | 3.4 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.3 ms | 10.3 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.4 ms | 2.7 ms | 3.2 ms | 0.8 ms | 4.4 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 254 | 5.0 ms | 5.1 ms | 5.7 ms | 3.2 ms | 21.8 ms | 0 | 246 | 1.9 ms |
| 2 | adapter | 267 | 1.1 ms | 2.3 ms | 3.4 ms | -0.5 ms | 3.9 ms | 2 | 233 | 1.9 ms |
| 5 | basyx | 220 | 3.7 ms | 5.0 ms | 7.6 ms | 1.6 ms | 9.7 ms | 0 | 280 | 2.3 ms |
| 5 | adapter | 202 | 2.0 ms | 5.3 ms | 6.3 ms | -0.7 ms | 6.5 ms | 10 | 298 | 2.3 ms |
| 10 | basyx | 206 | 1.6 ms | 4.1 ms | 5.4 ms | -2.7 ms | 5.8 ms | 22 | 294 | 2.9 ms |
| 10 | adapter | 22 | 27.4 ms | 119.8 ms | 155.6 ms | -0.7 ms | 155.6 ms | 2 | 478 | 2.9 ms |
| 20 | basyx | 191 | -35.5 ms | -2.5 ms | 2.7 ms | -52.9 ms | 3.3 ms | 186 | 309 | 38.4 ms |
| 20 | adapter | 15 | 25.4 ms | 91.2 ms | 91.2 ms | -13.1 ms | 91.2 ms | 3 | 485 | 38.4 ms |
| 50 | basyx | 215 | -77.7 ms | -15.6 ms | -7.2 ms | -96.8 ms | 1.6 ms | 214 | 285 | 82.1 ms |
| 50 | adapter | 16 | 0.5 ms | 69.5 ms | 69.5 ms | -34.4 ms | 69.5 ms | 6 | 484 | 82.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.2 ms | 69.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.4% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.6% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 501 | 1.0 ms | 2.0 ms | 2.4 ms | 70.1% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.6 ms | 17.1% |
| store | 501 | 0.2 ms | 0.2 ms | 0.4 ms | 11.2% |
| **pipeline** | 501 | 1.4 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.5 ms | 71.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.0% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.3 ms | 73.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 10.9% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 68% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.2 ms | 73.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 13.6% |
| store | 500 | 0.1 ms | 0.3 ms | 1.0 ms | 10.9% |
| **pipeline** | 500 | 1.3 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 27.4 ms — the decomposition accounts for about 5% of the measured latency; the remaining 26.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 71.3% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 15.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 25.4 ms — the decomposition accounts for about 5% of the measured latency; the remaining 24.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.4 ms | 72.0% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.6 ms | 1.3% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.2 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.7 ms | 3.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

