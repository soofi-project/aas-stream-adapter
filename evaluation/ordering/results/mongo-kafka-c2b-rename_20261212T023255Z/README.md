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

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:32:55Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/4656 | 403 | 403 | 0/97 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1769% | 16/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 11.8 ms | 16.1 ms | 1.7 ms | 23.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 7.9 ms | 10.9 ms | 0.0 ms | 16.9 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.5 ms | 10.3 ms | 11.9 ms | 1.4 ms | 13.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.7 ms | 6.2 ms | 7.6 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 6.3 ms | 7.0 ms | 8.9 ms | 0.0 ms | 12.5 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 500 | 2.1 ms | 3.6 ms | 6.9 ms | 0.0 ms | 9.4 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 114 | 3.7 ms | 12.3 ms | 28.6 ms | -15.9 ms | 42.4 ms | 5 | 386 | 6.2 ms |
| 5 | adapter | 500 | 2.8 ms | 12.9 ms | 42.3 ms | -16.6 ms | 46.4 ms | 14 | 0 | 6.2 ms |
| 10 | basyx | 97 | 0.0 ms | 6.4 ms | 30.0 ms | -6.4 ms | 30.0 ms | 43 | 403 | 7.6 ms |
| 10 | adapter | 500 | 9.3 ms | 32.9 ms | 48.4 ms | 0.0 ms | 50.7 ms | 0 | 0 | 7.6 ms |
| 20 | basyx | 112 | -4.3 ms | 1.7 ms | 6.1 ms | -14.0 ms | 8.9 ms | 92 | 388 | 10.2 ms |
| 20 | adapter | 500 | 193.7 ms | 227.1 ms | 229.5 ms | 4.0 ms | 231.1 ms | 0 | 0 | 10.2 ms |
| 50 | basyx | 135 | -11.7 ms | 29.9 ms | 31.8 ms | -27.6 ms | 57.0 ms | 114 | 365 | 16.7 ms |
| 50 | adapter | 500 | 118.9 ms | 167.5 ms | 177.6 ms | 2.3 ms | 180.3 ms | 0 | 0 | 16.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 38.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 36.5% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 22.9% |
| **pipeline** | 1000 | 2.2 ms | 3.4 ms | 4.2 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.8 ms | 1.6 ms | 1.9 ms | 44.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.6 ms | 0.8 ms | 1.0 ms | 32.7% |
| store | 501 | 0.4 ms | 0.5 ms | 0.7 ms | 21.2% |
| **pipeline** | 501 | 1.9 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 43.2% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.9 ms | 9.6% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 26.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 2.0 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 45.5% |
| handoff | 500 | 0.0 ms | 0.7 ms | 9.1 ms | 7.6% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.1 ms | 24.7% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 20.8% |
| **pipeline** | 500 | 1.9 ms | 3.3 ms | 36.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 67% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 2.7 ms | 47.8% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.0 ms | 6.5% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 23.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 20.7% |
| **pipeline** | 500 | 2.1 ms | 3.6 ms | 4.5 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 9.3 ms — the decomposition accounts for about 23% of the measured latency; the remaining 7.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.6 ms | 50.4% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.4 ms | 5.5% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.5 ms | 22.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 20.2% |
| **pipeline** | 500 | 1.9 ms | 3.8 ms | 4.7 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 193.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 191.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 3.2 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.5 ms | 21.9% |
| store | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 18.8% |
| **pipeline** | 500 | 1.4 ms | 3.9 ms | 5.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 118.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 117.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:35:27Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0173% | 1/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1526% | 10/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 7.2 ms | 11.5 ms | 1.6 ms | 15.5 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 2.8 ms | 6.9 ms | 0.0 ms | 10.6 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.2 ms | 8.8 ms | 10.8 ms | 1.5 ms | 12.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.5 ms | 4.1 ms | 7.3 ms | 0.0 ms | 7.7 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 253 | 5.9 ms | 6.3 ms | 10.3 ms | 0.0 ms | 12.2 ms | 0 | 247 | 4.4 ms |
| 2 | adapter | 500 | 1.7 ms | 3.3 ms | 7.2 ms | 0.0 ms | 8.4 ms | 0 | 0 | 4.4 ms |
| 5 | basyx | 131 | 3.0 ms | 4.5 ms | 6.1 ms | -8.3 ms | 6.4 ms | 14 | 369 | 5.7 ms |
| 5 | adapter | 500 | 2.3 ms | 4.5 ms | 5.9 ms | -11.1 ms | 13.9 ms | 9 | 0 | 5.7 ms |
| 10 | basyx | 114 | 0.5 ms | 4.3 ms | 4.6 ms | -4.8 ms | 4.9 ms | 49 | 386 | 6.8 ms |
| 10 | adapter | 500 | 4.6 ms | 7.7 ms | 9.0 ms | 0.7 ms | 10.1 ms | 0 | 0 | 6.8 ms |
| 20 | basyx | 108 | -5.3 ms | 1.1 ms | 3.1 ms | -11.0 ms | 4.0 ms | 94 | 392 | 10.0 ms |
| 20 | adapter | 500 | 175.8 ms | 205.6 ms | 206.9 ms | 1.6 ms | 208.1 ms | 0 | 0 | 10.0 ms |
| 50 | basyx | 115 | -24.2 ms | -4.8 ms | 12.2 ms | -34.3 ms | 15.9 ms | 110 | 385 | 30.0 ms |
| 50 | adapter | 500 | 201.1 ms | 275.6 ms | 285.8 ms | 1.7 ms | 287.9 ms | 0 | 0 | 30.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 50.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.6 ms | 0.7 ms | 27.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.6% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 1.9 ms | 51.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.5 ms | 0.6 ms | 0.7 ms | 27.5% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 19.1% |
| **pipeline** | 501 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 51.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 24.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.3% |
| **pipeline** | 500 | 1.6 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.1% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 68% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 51.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 23.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.8% |
| **pipeline** | 500 | 1.8 ms | 3.0 ms | 3.5 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 4.6 ms — the decomposition accounts for about 38% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.7 ms | 53.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.8% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 21.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 3.4 ms | 4.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 175.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 174.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.5 ms | 56.0% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.1 ms | 2.9% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.3 ms | 21.5% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.6% |
| **pipeline** | 500 | 1.3 ms | 3.4 ms | 4.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 201.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 199.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:37:56Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0859% | 8/9316 | 363 | 363 | 0/137 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 7.7 ms | 11.4 ms | 0.0 ms | 12.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.4 ms | 4.0 ms | 7.5 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 9.7 ms | 10.8 ms | 1.4 ms | 12.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 5.4 ms | 6.7 ms | 0.0 ms | 7.9 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 251 | 5.8 ms | 6.2 ms | 9.5 ms | 1.8 ms | 10.7 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 500 | 1.6 ms | 3.4 ms | 6.2 ms | 0.5 ms | 8.7 ms | 0 | 0 | 4.5 ms |
| 5 | basyx | 111 | 2.9 ms | 3.9 ms | 3.9 ms | -29.6 ms | 4.4 ms | 12 | 389 | 5.8 ms |
| 5 | adapter | 500 | 2.3 ms | 4.2 ms | 4.4 ms | -21.7 ms | 5.3 ms | 30 | 0 | 5.8 ms |
| 10 | basyx | 128 | 0.7 ms | 4.6 ms | 5.1 ms | -8.9 ms | 5.7 ms | 53 | 372 | 6.5 ms |
| 10 | adapter | 500 | 5.1 ms | 9.0 ms | 10.1 ms | -5.3 ms | 11.2 ms | 8 | 0 | 6.5 ms |
| 20 | basyx | 113 | -3.6 ms | 2.2 ms | 5.9 ms | -11.1 ms | 6.2 ms | 85 | 387 | 8.8 ms |
| 20 | adapter | 500 | 137.8 ms | 176.1 ms | 177.2 ms | 1.6 ms | 178.2 ms | 0 | 0 | 8.8 ms |
| 50 | basyx | 137 | -58.5 ms | -10.9 ms | -4.1 ms | -87.6 ms | -1.8 ms | 137 | 363 | 62.9 ms |
| 50 | adapter | 500 | 177.9 ms | 282.4 ms | 292.6 ms | 2.1 ms | 295.1 ms | 0 | 0 | 62.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 53.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 26.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.9% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.0 ms | 53.1% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 26.4% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.5% |
| **pipeline** | 501 | 1.5 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 52.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 23.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.1% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 53.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 3.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 22.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.6% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 52.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 4.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 22.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.6% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 5.1 ms — the decomposition accounts for about 34% of the measured latency; the remaining 3.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.2% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 22.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 18.6% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 137.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 136.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.3 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.9 ms | 2.3% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.7 ms | 21.7% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 17.9% |
| **pipeline** | 500 | 1.2 ms | 3.2 ms | 5.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 177.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 176.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:40:25Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0234% | 1/4278 | 407 | 407 | 0/93 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1126% | 7/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.7 ms | 10.7 ms | 1.5 ms | 13.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.5 ms | 6.4 ms | 0.0 ms | 10.4 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 9.4 ms | 10.9 ms | 0.0 ms | 14.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.4 ms | 4.3 ms | 6.6 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.8 ms | 6.1 ms | 6.6 ms | 1.8 ms | 10.9 ms | 0 | 248 | 4.4 ms |
| 2 | adapter | 500 | 1.7 ms | 3.3 ms | 3.8 ms | 0.0 ms | 7.8 ms | 0 | 0 | 4.4 ms |
| 5 | basyx | 116 | 3.1 ms | 4.2 ms | 6.0 ms | -15.3 ms | 6.1 ms | 8 | 384 | 5.6 ms |
| 5 | adapter | 500 | 2.3 ms | 4.5 ms | 5.4 ms | -17.0 ms | 8.7 ms | 18 | 0 | 5.6 ms |
| 10 | basyx | 118 | 0.0 ms | 4.0 ms | 6.3 ms | -4.9 ms | 7.1 ms | 53 | 382 | 6.6 ms |
| 10 | adapter | 500 | 4.5 ms | 8.1 ms | 8.9 ms | -0.5 ms | 10.6 ms | 1 | 0 | 6.6 ms |
| 20 | basyx | 93 | -4.1 ms | 2.1 ms | 3.8 ms | -9.5 ms | 3.8 ms | 75 | 407 | 9.7 ms |
| 20 | adapter | 500 | 154.1 ms | 193.6 ms | 196.7 ms | 1.5 ms | 197.3 ms | 0 | 0 | 9.7 ms |
| 50 | basyx | 112 | -51.6 ms | -16.6 ms | -13.3 ms | -74.0 ms | -8.1 ms | 112 | 388 | 56.9 ms |
| 50 | adapter | 500 | 198.8 ms | 285.7 ms | 292.3 ms | 1.4 ms | 296.7 ms | 0 | 0 | 56.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 52.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.2% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 501 | 0.8 ms | 1.6 ms | 1.9 ms | 52.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 26.5% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 19.1% |
| **pipeline** | 501 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 3.6% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.1% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.9 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.5% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 22.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 66% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 52.5% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 3.9% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 22.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 19.6% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 4.5 ms — the decomposition accounts for about 37% of the measured latency; the remaining 2.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.3 ms | 22.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 1.6 ms | 3.2 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 154.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 152.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.2 ms | 57.5% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 2.4% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.6 ms | 21.0% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 18.0% |
| **pipeline** | 500 | 1.2 ms | 3.2 ms | 4.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 198.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 197.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T02:42:53Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0234% | 1/4278 | 407 | 407 | 0/93 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1125% | 9/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 8.1 ms | 11.6 ms | 1.8 ms | 14.8 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.4 ms | 7.2 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 9.9 ms | 10.8 ms | 1.5 ms | 12.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 5.4 ms | 6.5 ms | 0.0 ms | 9.4 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 251 | 5.7 ms | 6.0 ms | 6.5 ms | 0.9 ms | 12.5 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 500 | 1.6 ms | 3.4 ms | 5.7 ms | 0.5 ms | 8.8 ms | 0 | 0 | 4.5 ms |
| 5 | basyx | 112 | 3.0 ms | 4.1 ms | 4.4 ms | -3.5 ms | 5.5 ms | 10 | 388 | 6.0 ms |
| 5 | adapter | 500 | 2.3 ms | 4.3 ms | 5.3 ms | -2.8 ms | 8.0 ms | 8 | 0 | 6.0 ms |
| 10 | basyx | 118 | 0.0 ms | 4.1 ms | 5.4 ms | -9.7 ms | 6.3 ms | 55 | 382 | 7.0 ms |
| 10 | adapter | 500 | 5.7 ms | 13.2 ms | 15.0 ms | 0.5 ms | 15.5 ms | 0 | 0 | 7.0 ms |
| 20 | basyx | 93 | -4.3 ms | 1.4 ms | 5.9 ms | -8.6 ms | 5.9 ms | 76 | 407 | 9.4 ms |
| 20 | adapter | 500 | 139.2 ms | 191.9 ms | 194.8 ms | 3.6 ms | 195.6 ms | 0 | 0 | 9.4 ms |
| 50 | basyx | 127 | -24.3 ms | -11.2 ms | -9.2 ms | -47.4 ms | -1.0 ms | 127 | 373 | 31.7 ms |
| 50 | adapter | 500 | 201.9 ms | 298.5 ms | 308.1 ms | 3.4 ms | 311.2 ms | 0 | 0 | 31.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 53.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.0% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.7 ms | 1.9 ms | 53.9% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.6 ms | 25.6% |
| store | 501 | 0.3 ms | 0.4 ms | 0.4 ms | 18.6% |
| **pipeline** | 501 | 1.5 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 3.4% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 24.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.9% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.5 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 22.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.9% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 66% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 3.7% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 22.6% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.6% |
| **pipeline** | 500 | 1.7 ms | 3.2 ms | 3.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 30% of the measured latency; the remaining 4.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.5 ms | 54.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.4% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 139.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 137.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.4 ms | 56.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 2.5% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.5 ms | 21.8% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.1% |
| **pipeline** | 500 | 1.2 ms | 3.1 ms | 4.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 201.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 200.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

