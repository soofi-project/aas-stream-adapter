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

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:37:40Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2299% | 24/10440 | 355 | 355 | 0/145 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.0 ms | 11.3 ms | 14.7 ms | 0.0 ms | 20.3 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 6.3 ms | 9.4 ms | 0.0 ms | 11.6 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.5 ms | 10.5 ms | 11.7 ms | 0.0 ms | 13.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.8 ms | 6.3 ms | 7.9 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 254 | 6.2 ms | 7.1 ms | 8.2 ms | 1.5 ms | 11.8 ms | 0 | 246 | 4.5 ms |
| 2 | adapter | 500 | 2.1 ms | 3.7 ms | 5.3 ms | 0.0 ms | 8.0 ms | 0 | 0 | 4.5 ms |
| 5 | basyx | 107 | 3.1 ms | 6.7 ms | 39.2 ms | -13.4 ms | 40.0 ms | 3 | 393 | 6.6 ms |
| 5 | adapter | 500 | 2.9 ms | 6.4 ms | 42.7 ms | -12.3 ms | 46.4 ms | 11 | 0 | 6.6 ms |
| 10 | basyx | 144 | 1.4 ms | 10.9 ms | 53.4 ms | -6.1 ms | 57.0 ms | 51 | 356 | 7.3 ms |
| 10 | adapter | 500 | 15.5 ms | 55.2 ms | 75.1 ms | 1.4 ms | 83.1 ms | 0 | 0 | 7.3 ms |
| 20 | basyx | 115 | -5.3 ms | 1.9 ms | 6.7 ms | -12.4 ms | 6.8 ms | 104 | 385 | 11.3 ms |
| 20 | adapter | 500 | 206.8 ms | 239.4 ms | 240.6 ms | 2.7 ms | 241.4 ms | 0 | 0 | 11.3 ms |
| 50 | basyx | 145 | -19.0 ms | 22.9 ms | 27.4 ms | -32.4 ms | 28.5 ms | 131 | 355 | 23.2 ms |
| 50 | adapter | 500 | 171.3 ms | 220.7 ms | 227.0 ms | 3.7 ms | 230.5 ms | 0 | 0 | 23.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 41.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 34.9% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 22.1% |
| **pipeline** | 1000 | 2.2 ms | 3.4 ms | 4.1 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 2.1 ms | 46.7% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.6 ms | 0.8 ms | 1.0 ms | 31.3% |
| store | 501 | 0.4 ms | 0.5 ms | 0.7 ms | 20.2% |
| **pipeline** | 501 | 2.0 ms | 3.0 ms | 3.4 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 46.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.8 ms | 7.5% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 25.8% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 2.0 ms | 3.0 ms | 3.2 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 47.5% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.8 ms | 6.5% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 24.5% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 20.3% |
| **pipeline** | 500 | 2.1 ms | 3.6 ms | 39.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.2 ms | 2.8 ms | 50.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 5.5% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 22.9% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 19.8% |
| **pipeline** | 500 | 2.1 ms | 3.7 ms | 32.5 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 15.5 ms — the decomposition accounts for about 14% of the measured latency; the remaining 13.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 3.1 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 3.5% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.6 ms | 22.0% |
| store | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 18.7% |
| **pipeline** | 500 | 1.9 ms | 3.9 ms | 5.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 206.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 204.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 3.3 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.4 ms | 2.7% |
| publish | 500 | 0.3 ms | 1.1 ms | 1.9 ms | 21.0% |
| store | 500 | 0.2 ms | 0.8 ms | 1.6 ms | 17.6% |
| **pipeline** | 500 | 1.4 ms | 4.1 ms | 5.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 171.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 169.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:40:13Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0153% | 1/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0250% | 1/4005 | 410 | 410 | 0/90 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0300% | 2/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 8.1 ms | 11.4 ms | 1.5 ms | 15.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.9 ms | 7.8 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 8.9 ms | 10.9 ms | 1.6 ms | 12.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.5 ms | 4.1 ms | 6.4 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 254 | 5.8 ms | 6.3 ms | 10.1 ms | 0.0 ms | 12.1 ms | 0 | 246 | 4.4 ms |
| 2 | adapter | 500 | 1.7 ms | 3.7 ms | 7.2 ms | 0.0 ms | 9.3 ms | 0 | 0 | 4.4 ms |
| 5 | basyx | 143 | 2.1 ms | 4.8 ms | 6.6 ms | -15.2 ms | 6.8 ms | 27 | 357 | 5.7 ms |
| 5 | adapter | 500 | 2.3 ms | 4.3 ms | 5.3 ms | -24.3 ms | 9.3 ms | 8 | 0 | 5.7 ms |
| 10 | basyx | 115 | -0.6 ms | 3.8 ms | 6.3 ms | -5.8 ms | 8.2 ms | 62 | 385 | 7.2 ms |
| 10 | adapter | 500 | 6.1 ms | 10.6 ms | 12.6 ms | 1.0 ms | 14.3 ms | 0 | 0 | 7.2 ms |
| 20 | basyx | 90 | -6.0 ms | 0.0 ms | 4.3 ms | -12.6 ms | 4.3 ms | 83 | 410 | 11.2 ms |
| 20 | adapter | 500 | 193.3 ms | 228.5 ms | 234.1 ms | 1.5 ms | 234.9 ms | 0 | 0 | 11.2 ms |
| 50 | basyx | 116 | -64.8 ms | -21.7 ms | -18.5 ms | -107.0 ms | -16.9 ms | 116 | 384 | 68.7 ms |
| 50 | adapter | 500 | 175.6 ms | 243.6 ms | 252.8 ms | 1.6 ms | 256.8 ms | 0 | 0 | 68.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 52.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 26.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.7% |
| **pipeline** | 1000 | 1.7 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 2.0 ms | 54.0% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 25.7% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.4% |
| **pipeline** | 501 | 1.7 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 55.0% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 23.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.5% |
| **pipeline** | 500 | 1.7 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 55.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 22.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.5% |
| **pipeline** | 500 | 1.7 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 73% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.1 ms | 2.5 ms | 54.5% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.9% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 22.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.0% |
| **pipeline** | 500 | 1.8 ms | 3.4 ms | 3.8 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 6.1 ms — the decomposition accounts for about 29% of the measured latency; the remaining 4.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.8 ms | 55.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.0 ms | 3.1% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.6 ms | 22.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 3.5 ms | 4.6 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 193.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 191.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.8 ms | 58.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.7 ms | 20.8% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.3% |
| **pipeline** | 500 | 1.3 ms | 3.4 ms | 5.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 175.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 174.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:42:41Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2318% | 16/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 8.7 ms | 11.4 ms | 1.5 ms | 14.4 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.3 ms | 7.3 ms | 0.0 ms | 10.3 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 8.7 ms | 10.7 ms | 1.5 ms | 12.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.6 ms | 4.7 ms | 6.2 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 253 | 5.8 ms | 6.2 ms | 8.6 ms | 0.0 ms | 10.1 ms | 0 | 247 | 4.6 ms |
| 2 | adapter | 500 | 1.9 ms | 3.7 ms | 4.9 ms | 0.0 ms | 8.3 ms | 0 | 0 | 4.6 ms |
| 5 | basyx | 121 | 2.5 ms | 5.8 ms | 6.7 ms | -8.4 ms | 6.9 ms | 5 | 379 | 5.8 ms |
| 5 | adapter | 500 | 2.3 ms | 4.5 ms | 5.5 ms | 0.0 ms | 9.0 ms | 0 | 0 | 5.8 ms |
| 10 | basyx | 117 | -0.5 ms | 4.1 ms | 6.4 ms | -7.0 ms | 6.6 ms | 60 | 383 | 7.1 ms |
| 10 | adapter | 500 | 6.4 ms | 9.7 ms | 10.7 ms | 0.0 ms | 11.2 ms | 0 | 0 | 7.1 ms |
| 20 | basyx | 106 | -4.4 ms | 0.0 ms | 1.6 ms | -10.0 ms | 6.4 ms | 100 | 394 | 10.3 ms |
| 20 | adapter | 500 | 166.8 ms | 217.5 ms | 219.7 ms | 1.6 ms | 221.6 ms | 0 | 0 | 10.3 ms |
| 50 | basyx | 118 | -55.1 ms | -13.1 ms | -7.4 ms | -90.0 ms | -4.3 ms | 118 | 382 | 62.3 ms |
| 50 | adapter | 500 | 164.8 ms | 266.1 ms | 269.8 ms | 2.2 ms | 271.4 ms | 0 | 0 | 62.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.1 ms | 54.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 25.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 1000 | 1.6 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.9 ms | 1.9 ms | 2.2 ms | 54.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 25.5% |
| store | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 18.0% |
| **pipeline** | 501 | 1.7 ms | 2.8 ms | 3.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.2 ms | 57.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 22.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 17.1% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 86% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.2 ms | 56.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 21.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.4% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 2.2 ms | 2.4 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 21.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.0% |
| **pipeline** | 500 | 1.7 ms | 3.2 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 6.4 ms — the decomposition accounts for about 27% of the measured latency; the remaining 4.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.7 ms | 58.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.4 ms | 20.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 17.3% |
| **pipeline** | 500 | 1.6 ms | 3.3 ms | 4.4 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 166.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 165.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 60.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 1.7% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 19.9% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 16.8% |
| **pipeline** | 500 | 1.3 ms | 3.0 ms | 4.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 164.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 163.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:45:10Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/4465 | 405 | 405 | 0/95 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0774% | 7/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.8 ms | 11.0 ms | 0.0 ms | 14.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.5 ms | 6.5 ms | 0.0 ms | 9.2 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 9.5 ms | 10.8 ms | 1.5 ms | 17.2 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.4 ms | 4.9 ms | 6.6 ms | 0.0 ms | 12.4 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 3.9 ms | 6.0 ms | 7.4 ms | 0.0 ms | 9.7 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 500 | 1.6 ms | 6.2 ms | 8.5 ms | 0.0 ms | 9.1 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 136 | 2.3 ms | 4.9 ms | 8.0 ms | -4.4 ms | 10.7 ms | 11 | 364 | 5.6 ms |
| 5 | adapter | 500 | 2.2 ms | 4.7 ms | 8.6 ms | 0.0 ms | 10.7 ms | 0 | 0 | 5.6 ms |
| 10 | basyx | 118 | -1.1 ms | 3.9 ms | 6.4 ms | -20.2 ms | 7.0 ms | 67 | 382 | 7.3 ms |
| 10 | adapter | 500 | 5.2 ms | 8.9 ms | 9.8 ms | 0.0 ms | 10.7 ms | 0 | 0 | 7.3 ms |
| 20 | basyx | 95 | -5.3 ms | 0.5 ms | 2.2 ms | -11.0 ms | 2.2 ms | 86 | 405 | 10.6 ms |
| 20 | adapter | 500 | 149.4 ms | 216.5 ms | 218.8 ms | 1.0 ms | 219.8 ms | 0 | 0 | 10.6 ms |
| 50 | basyx | 135 | -57.6 ms | -23.3 ms | -8.4 ms | -85.0 ms | -2.1 ms | 135 | 365 | 58.8 ms |
| 50 | adapter | 500 | 202.4 ms | 303.3 ms | 312.4 ms | 1.7 ms | 315.6 ms | 0 | 0 | 58.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.0 ms | 56.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 17.8% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 2.0 ms | 55.5% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.7 ms | 24.6% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 17.9% |
| **pipeline** | 501 | 1.6 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 57.2% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.8% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 22.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.2% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.5% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.6% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 21.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.9% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 73% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.6 ms | 56.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.3% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 21.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.6 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 5.2 ms — the decomposition accounts for about 33% of the measured latency; the remaining 3.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.5 ms | 59.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 20.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 17.6% |
| **pipeline** | 500 | 1.5 ms | 3.1 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 149.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 147.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.8 ms | 60.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.0 ms | 1.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 19.9% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 16.7% |
| **pipeline** | 500 | 1.3 ms | 3.0 ms | 4.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 202.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 201.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:47:39Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0404% | 2/4950 | 400 | 400 | 0/100 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0483% | 3/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 8.0 ms | 11.1 ms | 0.0 ms | 14.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.9 ms | 7.4 ms | 0.0 ms | 11.2 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 8.8 ms | 10.9 ms | 0.0 ms | 14.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 4.3 ms | 6.5 ms | 0.0 ms | 11.2 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 252 | 5.7 ms | 6.1 ms | 7.0 ms | 0.0 ms | 10.2 ms | 0 | 248 | 4.6 ms |
| 2 | adapter | 500 | 1.6 ms | 3.5 ms | 5.1 ms | 0.0 ms | 6.6 ms | 0 | 0 | 4.6 ms |
| 5 | basyx | 107 | 2.5 ms | 3.7 ms | 6.3 ms | 0.0 ms | 6.7 ms | 0 | 393 | 5.9 ms |
| 5 | adapter | 500 | 2.3 ms | 4.5 ms | 7.6 ms | 0.0 ms | 11.5 ms | 0 | 0 | 5.9 ms |
| 10 | basyx | 118 | 0.0 ms | 4.3 ms | 6.3 ms | -6.9 ms | 8.7 ms | 53 | 382 | 7.0 ms |
| 10 | adapter | 500 | 6.7 ms | 80.5 ms | 110.5 ms | 1.0 ms | 118.9 ms | 0 | 0 | 7.0 ms |
| 20 | basyx | 100 | -4.8 ms | 1.2 ms | 3.0 ms | -11.9 ms | 4.7 ms | 88 | 400 | 10.6 ms |
| 20 | adapter | 500 | 157.2 ms | 213.8 ms | 216.0 ms | 1.0 ms | 217.7 ms | 0 | 0 | 10.6 ms |
| 50 | basyx | 112 | -66.7 ms | -21.7 ms | -3.3 ms | -96.1 ms | -3.3 ms | 112 | 388 | 71.1 ms |
| 50 | adapter | 500 | 181.7 ms | 272.7 ms | 282.1 ms | 2.2 ms | 283.8 ms | 0 | 0 | 71.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 55.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.4% |
| **pipeline** | 1000 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 501 | 0.8 ms | 1.8 ms | 2.0 ms | 55.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 24.7% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 18.0% |
| **pipeline** | 501 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 56.5% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.4% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.4% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 21.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.0% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 70% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.5 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 21.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.4 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 26% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 58.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 20.9% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 3.7 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 157.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 155.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.6 ms | 60.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 20.3% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 16.7% |
| **pipeline** | 500 | 1.3 ms | 3.0 ms | 4.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 181.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 180.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

