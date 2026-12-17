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

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T23:04:51Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/40755 | 214 | 214 | 0/286 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/24976 | 276 | 276 | 0/224 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0109% | 1/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0210% | 1/4753 | 402 | 402 | 0/98 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0300% | 3/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21 | 493 | 493 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 11.7 ms | 14.3 ms | 1.8 ms | 16.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 6.7 ms | 10.1 ms | 0.0 ms | 12.4 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.5 ms | 10.2 ms | 11.6 ms | 2.0 ms | 14.0 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.7 ms | 4.4 ms | 6.9 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 254 | 5.9 ms | 6.9 ms | 8.7 ms | 0.5 ms | 9.3 ms | 0 | 246 | 4.5 ms |
| 2 | adapter | 286 | 1.7 ms | 2.9 ms | 4.6 ms | 0.0 ms | 6.2 ms | 0 | 214 | 4.5 ms |
| 5 | basyx | 128 | 2.7 ms | 5.4 ms | 11.2 ms | -1.6 ms | 11.8 ms | 8 | 372 | 6.0 ms |
| 5 | adapter | 224 | 1.7 ms | 4.6 ms | 14.9 ms | -0.6 ms | 19.7 ms | 1 | 276 | 6.0 ms |
| 10 | basyx | 136 | 1.0 ms | 4.0 ms | 4.9 ms | -6.6 ms | 5.2 ms | 61 | 364 | 7.3 ms |
| 10 | adapter | 112 | 2.4 ms | 6.5 ms | 7.3 ms | -1.6 ms | 7.4 ms | 5 | 388 | 7.3 ms |
| 20 | basyx | 98 | -6.1 ms | 1.4 ms | 6.3 ms | -14.4 ms | 6.3 ms | 91 | 402 | 12.2 ms |
| 20 | adapter | 12 | 4.2 ms | 208.4 ms | 208.4 ms | -1.2 ms | 208.4 ms | 1 | 488 | 12.2 ms |
| 50 | basyx | 142 | -15.3 ms | 28.7 ms | 36.6 ms | -33.5 ms | 36.6 ms | 121 | 358 | 21.4 ms |
| 50 | adapter | 7 | -4.0 ms | 137.2 ms | 137.2 ms | -5.9 ms | 137.2 ms | 5 | 493 | 21.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 41.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 34.9% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 22.0% |
| **pipeline** | 1000 | 2.2 ms | 3.4 ms | 4.1 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.9 ms | 1.7 ms | 1.9 ms | 46.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.6 ms | 0.8 ms | 0.9 ms | 31.4% |
| store | 501 | 0.4 ms | 0.5 ms | 0.7 ms | 20.4% |
| **pipeline** | 501 | 2.0 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 46.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.9 ms | 7.3% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 26.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 2.0 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 50.3% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.7 ms | 5.3% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.0 ms | 23.4% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 19.7% |
| **pipeline** | 500 | 1.9 ms | 3.1 ms | 3.8 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.5 ms | 50.8% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 4.9% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 23.1% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 19.9% |
| **pipeline** | 500 | 2.1 ms | 3.5 ms | 4.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.4 ms — the decomposition accounts for about 88% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 3.3 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 3.9% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.4 ms | 21.9% |
| store | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 18.5% |
| **pipeline** | 500 | 1.8 ms | 3.7 ms | 4.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 4.2 ms — the decomposition accounts for about 43% of the measured latency; the remaining 2.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.8 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.4 ms | 2.9% |
| publish | 500 | 0.3 ms | 1.0 ms | 1.5 ms | 21.1% |
| store | 500 | 0.3 ms | 0.9 ms | 1.5 ms | 18.1% |
| **pipeline** | 500 | 1.4 ms | 4.1 ms | 5.4 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T23:07:24Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31375 | 249 | 249 | 0/251 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/24976 | 276 | 276 | 0/224 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0114% | 1/8778 | 367 | 367 | 0/133 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/4950 | 400 | 400 | 0/100 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/136 | 483 | 483 | 0/17 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0507% | 5/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 10.4 ms | 12.7 ms | 0.0 ms | 15.0 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.6 ms | 5.7 ms | 8.2 ms | 0.0 ms | 10.3 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 6.2 ms | 9.3 ms | 11.3 ms | 0.0 ms | 12.7 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.5 ms | 4.6 ms | 7.1 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 251 | 5.5 ms | 6.2 ms | 6.6 ms | 0.5 ms | 9.9 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 276 | 1.6 ms | 2.7 ms | 5.3 ms | 0.0 ms | 6.2 ms | 0 | 224 | 4.5 ms |
| 5 | basyx | 120 | 2.6 ms | 4.9 ms | 6.7 ms | -15.7 ms | 6.9 ms | 9 | 380 | 5.8 ms |
| 5 | adapter | 224 | 1.7 ms | 3.3 ms | 4.2 ms | -17.3 ms | 7.9 ms | 9 | 276 | 5.8 ms |
| 10 | basyx | 133 | 0.0 ms | 4.2 ms | 5.3 ms | -5.8 ms | 6.0 ms | 62 | 367 | 7.1 ms |
| 10 | adapter | 100 | 2.3 ms | 6.4 ms | 10.9 ms | -2.8 ms | 12.4 ms | 6 | 400 | 7.1 ms |
| 20 | basyx | 111 | -5.7 ms | 1.0 ms | 4.0 ms | -15.7 ms | 6.0 ms | 105 | 389 | 11.4 ms |
| 20 | adapter | 17 | 6.3 ms | 189.4 ms | 189.4 ms | -0.5 ms | 189.4 ms | 1 | 483 | 11.4 ms |
| 50 | basyx | 141 | -49.6 ms | -18.4 ms | -11.8 ms | -70.1 ms | -3.6 ms | 141 | 359 | 51.7 ms |
| 50 | adapter | 11 | 32.7 ms | 252.4 ms | 252.4 ms | -18.2 ms | 252.4 ms | 3 | 489 | 51.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 53.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 26.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 1000 | 1.7 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.9 ms | 1.7 ms | 2.0 ms | 54.2% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 26.0% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 17.8% |
| **pipeline** | 501 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 23.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.4% |
| **pipeline** | 500 | 1.7 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 54.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 22.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.0% |
| **pipeline** | 500 | 1.7 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 2.6 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.2% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.0% |
| **pipeline** | 500 | 1.9 ms | 3.2 ms | 3.7 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 81% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.6 ms | 57.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 2.5% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 21.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 6.3 ms — the decomposition accounts for about 26% of the measured latency; the remaining 4.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.9 ms | 60.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.9 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 19.9% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.2% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 32.7 ms — the decomposition accounts for about 4% of the measured latency; the remaining 31.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T23:09:52Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/37128 | 227 | 227 | 0/273 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/24531 | 278 | 278 | 0/222 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0255% | 1/3916 | 411 | 411 | 0/89 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36 | 491 | 491 | 0/9 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1966% | 12/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36 | 491 | 491 | 0/9 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 8.5 ms | 11.4 ms | 0.5 ms | 15.2 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.5 ms | 7.5 ms | -1.0 ms | 9.8 ms | 1 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 9.9 ms | 11.4 ms | 1.5 ms | 12.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.5 ms | 5.1 ms | 6.9 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.7 ms | 6.1 ms | 6.4 ms | 1.2 ms | 12.7 ms | 0 | 248 | 4.7 ms |
| 2 | adapter | 273 | 1.5 ms | 2.6 ms | 4.0 ms | 0.0 ms | 8.6 ms | 0 | 227 | 4.7 ms |
| 5 | basyx | 119 | 2.6 ms | 5.7 ms | 6.9 ms | -13.2 ms | 6.9 ms | 9 | 381 | 5.8 ms |
| 5 | adapter | 222 | 1.5 ms | 3.6 ms | 5.3 ms | -14.6 ms | 8.2 ms | 17 | 278 | 5.8 ms |
| 10 | basyx | 119 | 0.0 ms | 3.8 ms | 4.5 ms | -7.0 ms | 4.8 ms | 58 | 381 | 7.2 ms |
| 10 | adapter | 106 | 1.9 ms | 5.6 ms | 6.0 ms | -1.1 ms | 6.6 ms | 7 | 394 | 7.2 ms |
| 20 | basyx | 89 | -5.8 ms | -1.0 ms | 5.4 ms | -14.3 ms | 5.4 ms | 86 | 411 | 11.7 ms |
| 20 | adapter | 9 | 3.2 ms | 40.0 ms | 40.0 ms | -3.2 ms | 40.0 ms | 2 | 491 | 11.7 ms |
| 50 | basyx | 111 | -53.6 ms | -12.1 ms | -8.6 ms | -92.7 ms | -4.1 ms | 111 | 389 | 58.8 ms |
| 50 | adapter | 9 | 0.0 ms | 203.6 ms | 203.6 ms | -11.2 ms | 203.6 ms | 4 | 491 | 58.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 54.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.4% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.0 ms | 54.8% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 24.8% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.5% |
| **pipeline** | 501 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 1.7% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.5% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.2% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.9% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 21.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 56.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.6% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 21.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.9 ms | 58.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 21.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 17.5% |
| **pipeline** | 500 | 1.6 ms | 3.3 ms | 4.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 49% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.6 ms | 60.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.9 ms | 1.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 19.8% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.0% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.8 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T23:12:21Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31878 | 247 | 247 | 0/253 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/43660 | 204 | 204 | 0/296 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7750 | 375 | 375 | 0/125 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/3570 | 415 | 415 | 0/85 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1211% | 10/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55 | 489 | 489 | 0/11 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.3 ms | 10.8 ms | 1.5 ms | 13.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.1 ms | 6.9 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 8.7 ms | 11.0 ms | 0.0 ms | 14.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.4 ms | 3.8 ms | 7.2 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 253 | 5.7 ms | 6.2 ms | 9.5 ms | 0.5 ms | 11.1 ms | 0 | 247 | 4.5 ms |
| 2 | adapter | 296 | 1.6 ms | 2.8 ms | 4.2 ms | -1.1 ms | 6.5 ms | 2 | 204 | 4.5 ms |
| 5 | basyx | 112 | 2.6 ms | 4.1 ms | 5.9 ms | -1.3 ms | 10.4 ms | 6 | 388 | 6.0 ms |
| 5 | adapter | 213 | 1.6 ms | 70.7 ms | 103.9 ms | -0.6 ms | 110.4 ms | 6 | 287 | 6.0 ms |
| 10 | basyx | 125 | -0.5 ms | 3.7 ms | 4.7 ms | -5.9 ms | 6.6 ms | 63 | 375 | 7.3 ms |
| 10 | adapter | 85 | 2.0 ms | 6.5 ms | 8.6 ms | -0.6 ms | 8.6 ms | 4 | 415 | 7.3 ms |
| 20 | basyx | 113 | -4.7 ms | 0.0 ms | 0.5 ms | -12.3 ms | 5.1 ms | 106 | 387 | 10.4 ms |
| 20 | adapter | 11 | 2.1 ms | 128.0 ms | 128.0 ms | -1.1 ms | 128.0 ms | 1 | 489 | 10.4 ms |
| 50 | basyx | 129 | -83.9 ms | -20.2 ms | -9.3 ms | -131.6 ms | -8.2 ms | 129 | 371 | 88.0 ms |
| 50 | adapter | 11 | 62.7 ms | 156.0 ms | 156.0 ms | -80.3 ms | 156.0 ms | 5 | 489 | 88.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 55.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.0 ms | 55.9% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 24.2% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 17.8% |
| **pipeline** | 501 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 57.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.3% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 22.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.2% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.4% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 21.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.6% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 2.5 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 3.3% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.3% |
| **pipeline** | 500 | 1.8 ms | 3.3 ms | 3.8 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.6 ms | 59.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 20.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 17.5% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 72% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 60.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.6% |
| publish | 500 | 0.2 ms | 0.9 ms | 1.4 ms | 19.9% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 16.8% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 4.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 62.7 ms — the decomposition accounts for about 2% of the measured latency; the remaining 61.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T23:14:49Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/51360 | 179 | 179 | 0/321 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/25651 | 273 | 273 | 0/227 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0119% | 1/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0176% | 1/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0430% | 2/4656 | 403 | 403 | 0/97 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/78 | 487 | 487 | 0/13 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.9 ms | 11.4 ms | 0.0 ms | 16.5 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.1 ms | 7.6 ms | 0.0 ms | 15.0 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 10.0 ms | 10.8 ms | 0.5 ms | 12.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.5 ms | 5.3 ms | 7.1 ms | 0.0 ms | 9.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 254 | 5.4 ms | 6.1 ms | 6.3 ms | 0.0 ms | 11.0 ms | 0 | 246 | 4.4 ms |
| 2 | adapter | 321 | 1.5 ms | 2.9 ms | 3.5 ms | -0.6 ms | 6.4 ms | 3 | 179 | 4.4 ms |
| 5 | basyx | 115 | 2.2 ms | 3.9 ms | 8.1 ms | -2.9 ms | 9.2 ms | 6 | 385 | 5.9 ms |
| 5 | adapter | 227 | 1.3 ms | 3.1 ms | 6.3 ms | -1.7 ms | 8.7 ms | 3 | 273 | 5.9 ms |
| 10 | basyx | 130 | -0.5 ms | 4.0 ms | 5.7 ms | -8.2 ms | 7.5 ms | 71 | 370 | 7.1 ms |
| 10 | adapter | 120 | 1.6 ms | 4.8 ms | 6.8 ms | -1.6 ms | 7.0 ms | 7 | 380 | 7.1 ms |
| 20 | basyx | 107 | -4.9 ms | 1.0 ms | 2.8 ms | -11.8 ms | 4.3 ms | 98 | 393 | 10.9 ms |
| 20 | adapter | 14 | 8.4 ms | 193.4 ms | 193.4 ms | -2.2 ms | 193.4 ms | 1 | 486 | 10.9 ms |
| 50 | basyx | 97 | -74.9 ms | -19.4 ms | -14.7 ms | -106.6 ms | -14.7 ms | 97 | 403 | 75.1 ms |
| 50 | adapter | 13 | 17.8 ms | 284.8 ms | 284.8 ms | -22.7 ms | 284.8 ms | 4 | 487 | 75.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 55.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 17.7% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.9 ms | 1.6 ms | 2.0 ms | 55.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 24.6% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 17.9% |
| **pipeline** | 501 | 1.6 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.3% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.1% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.5% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 21.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.9% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 55.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.6% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.2% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 3.5 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.6 ms | 58.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.8 ms | 2.2% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 20.4% |
| store | 500 | 0.3 ms | 0.6 ms | 1.1 ms | 17.3% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 8.4 ms — the decomposition accounts for about 18% of the measured latency; the remaining 6.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.7 ms | 60.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.8 ms | 1.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 19.7% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 16.9% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 4.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 17.8 ms — the decomposition accounts for about 7% of the measured latency; the remaining 16.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

