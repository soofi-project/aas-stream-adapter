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

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:17:38Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31878 | 247 | 247 | 0/253 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9730 | 360 | 360 | 0/140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0153% | 1/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1269% | 12/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.0 ms | 10.9 ms | 13.8 ms | 0.0 ms | 17.3 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 5.8 ms | 8.7 ms | 0.0 ms | 13.3 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.5 ms | 9.7 ms | 11.9 ms | 2.0 ms | 13.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.7 ms | 4.2 ms | 7.7 ms | 0.0 ms | 8.9 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 253 | 6.1 ms | 7.0 ms | 10.0 ms | 0.0 ms | 11.8 ms | 0 | 247 | 4.4 ms |
| 2 | adapter | 500 | 2.1 ms | 3.6 ms | 7.4 ms | 0.0 ms | 8.5 ms | 0 | 0 | 4.4 ms |
| 5 | basyx | 109 | 3.1 ms | 6.7 ms | 7.7 ms | -3.2 ms | 9.7 ms | 1 | 391 | 6.4 ms |
| 5 | adapter | 500 | 2.7 ms | 41.2 ms | 98.1 ms | -3.2 ms | 114.2 ms | 5 | 0 | 6.4 ms |
| 10 | basyx | 140 | 0.5 ms | 23.9 ms | 67.1 ms | -6.4 ms | 68.7 ms | 62 | 360 | 7.2 ms |
| 10 | adapter | 500 | 33.5 ms | 89.3 ms | 91.3 ms | 1.1 ms | 92.8 ms | 0 | 0 | 7.2 ms |
| 20 | basyx | 115 | -5.2 ms | 7.4 ms | 9.1 ms | -14.2 ms | 11.1 ms | 98 | 385 | 11.6 ms |
| 20 | adapter | 500 | 161.7 ms | 321.6 ms | 335.5 ms | 1.6 ms | 337.1 ms | 0 | 0 | 11.6 ms |
| 50 | basyx | 138 | -23.3 ms | 1.6 ms | 13.4 ms | -38.1 ms | 15.9 ms | 128 | 362 | 29.9 ms |
| 50 | adapter | 500 | 184.5 ms | 241.8 ms | 248.9 ms | 2.2 ms | 251.7 ms | 0 | 0 | 29.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 41.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.6 ms | 35.1% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 21.8% |
| **pipeline** | 1000 | 2.2 ms | 3.3 ms | 4.3 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.0 ms | 46.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.9 ms | 31.1% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 20.5% |
| **pipeline** | 500 | 1.9 ms | 2.9 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 46.1% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.7 ms | 8.1% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 25.6% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 18.8% |
| **pipeline** | 500 | 2.0 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 50.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 5.0% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 23.7% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 19.8% |
| **pipeline** | 500 | 1.9 ms | 3.0 ms | 3.6 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 69% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.2 ms | 2.9 ms | 50.7% |
| handoff | 500 | 0.0 ms | 0.6 ms | 3.8 ms | 5.3% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.7 ms | 23.3% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 19.3% |
| **pipeline** | 500 | 2.0 ms | 3.8 ms | 36.5 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 33.5 ms — the decomposition accounts for about 6% of the measured latency; the remaining 31.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.8 ms | 51.7% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.4 ms | 4.9% |
| publish | 500 | 0.5 ms | 0.9 ms | 2.1 ms | 22.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 19.6% |
| **pipeline** | 500 | 2.1 ms | 4.1 ms | 15.5 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 161.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 159.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 58.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.1 ms | 2.3% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.3 ms | 20.8% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 17.7% |
| **pipeline** | 500 | 1.4 ms | 3.2 ms | 5.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 184.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 183.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:20:09Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32131 | 246 | 246 | 0/254 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8646 | 368 | 368 | 0/132 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2329% | 15/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 8.3 ms | 11.3 ms | 0.0 ms | 13.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.6 ms | 7.1 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.1 ms | 8.8 ms | 11.9 ms | 0.0 ms | 13.4 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.5 ms | 4.8 ms | 7.4 ms | 0.0 ms | 9.1 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 254 | 5.7 ms | 6.4 ms | 9.6 ms | 0.0 ms | 13.8 ms | 0 | 246 | 4.4 ms |
| 2 | adapter | 500 | 1.7 ms | 3.6 ms | 6.5 ms | -0.8 ms | 9.9 ms | 1 | 0 | 4.4 ms |
| 5 | basyx | 117 | 2.5 ms | 4.5 ms | 6.9 ms | -3.1 ms | 8.6 ms | 7 | 383 | 6.0 ms |
| 5 | adapter | 500 | 2.3 ms | 4.3 ms | 8.3 ms | 0.0 ms | 11.1 ms | 0 | 0 | 6.0 ms |
| 10 | basyx | 132 | 0.0 ms | 3.7 ms | 4.0 ms | -5.1 ms | 5.8 ms | 64 | 368 | 6.8 ms |
| 10 | adapter | 500 | 7.8 ms | 10.5 ms | 11.6 ms | 1.1 ms | 12.4 ms | 0 | 0 | 6.8 ms |
| 20 | basyx | 118 | -4.0 ms | 1.0 ms | 2.5 ms | -9.6 ms | 4.9 ms | 104 | 382 | 10.1 ms |
| 20 | adapter | 500 | 142.9 ms | 197.1 ms | 199.9 ms | 2.1 ms | 200.9 ms | 0 | 0 | 10.1 ms |
| 50 | basyx | 114 | -55.6 ms | -16.9 ms | -7.5 ms | -90.6 ms | -5.2 ms | 114 | 386 | 62.9 ms |
| 50 | adapter | 500 | 179.2 ms | 278.6 ms | 290.6 ms | 3.1 ms | 293.1 ms | 0 | 0 | 62.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 54.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 1000 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 55.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 25.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 17.8% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 3.0% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 23.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.7 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.9% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 22.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.6% |
| **pipeline** | 500 | 1.7 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 3.6% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 22.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.4% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 3.4 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 7.8 ms — the decomposition accounts for about 24% of the measured latency; the remaining 6.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 55.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 2.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 21.2% |
| store | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 18.8% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 4.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 142.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 141.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.7 ms | 58.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.0 ms | 2.2% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.8 ms | 20.6% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 17.6% |
| **pipeline** | 500 | 1.4 ms | 3.5 ms | 5.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 179.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 177.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:22:37Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31878 | 247 | 247 | 0/253 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5151 | 398 | 398 | 0/102 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0373% | 2/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 8.1 ms | 11.1 ms | 0.0 ms | 14.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.5 ms | 6.8 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.0 ms | 6.8 ms | 10.4 ms | 0.0 ms | 14.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 2.9 ms | 6.3 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 253 | 5.6 ms | 6.1 ms | 8.7 ms | -4.5 ms | 10.3 ms | 2 | 247 | 4.5 ms |
| 2 | adapter | 500 | 1.6 ms | 3.5 ms | 6.6 ms | -8.8 ms | 9.4 ms | 3 | 0 | 4.5 ms |
| 5 | basyx | 105 | 2.4 ms | 3.6 ms | 3.9 ms | -1.6 ms | 4.1 ms | 3 | 395 | 6.0 ms |
| 5 | adapter | 500 | 2.3 ms | 4.7 ms | 7.6 ms | -2.6 ms | 12.2 ms | 6 | 0 | 6.0 ms |
| 10 | basyx | 123 | -0.5 ms | 3.5 ms | 4.5 ms | -4.6 ms | 4.8 ms | 62 | 377 | 6.9 ms |
| 10 | adapter | 500 | 6.7 ms | 11.0 ms | 12.1 ms | 0.0 ms | 13.0 ms | 0 | 0 | 6.9 ms |
| 20 | basyx | 102 | -5.0 ms | -0.5 ms | 0.0 ms | -10.3 ms | 2.8 ms | 100 | 398 | 10.4 ms |
| 20 | adapter | 500 | 144.5 ms | 196.9 ms | 200.8 ms | 1.6 ms | 202.0 ms | 0 | 0 | 10.4 ms |
| 50 | basyx | 104 | -70.1 ms | -14.9 ms | -5.6 ms | -102.7 ms | -3.8 ms | 104 | 396 | 74.3 ms |
| 50 | adapter | 500 | 182.0 ms | 276.7 ms | 288.6 ms | 2.2 ms | 292.8 ms | 0 | 0 | 74.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 54.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 25.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.4% |
| **pipeline** | 1000 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 55.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 55.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.1% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.8 ms | 21.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.7% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 69% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.3 ms | 56.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 21.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.5 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 24% of the measured latency; the remaining 5.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.3 ms | 58.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 20.7% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 144.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 143.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.2 ms | 59.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.2 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 19.9% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 17.3% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 4.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 182.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 180.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:25:04Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0150% | 1/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0965% | 6/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.2 ms | 11.4 ms | 1.5 ms | 13.8 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.4 ms | 7.3 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 7.1 ms | 10.7 ms | 1.6 ms | 14.1 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.4 ms | 2.9 ms | 6.1 ms | 0.0 ms | 9.3 ms | 0 | 0 | 4.0 ms |
| 2 | basyx | 251 | 4.7 ms | 6.0 ms | 7.2 ms | 0.5 ms | 10.2 ms | 0 | 249 | 4.5 ms |
| 2 | adapter | 500 | 1.6 ms | 3.4 ms | 6.0 ms | 0.0 ms | 9.0 ms | 0 | 0 | 4.5 ms |
| 5 | basyx | 129 | 2.3 ms | 5.1 ms | 6.7 ms | -5.1 ms | 8.8 ms | 8 | 371 | 5.7 ms |
| 5 | adapter | 500 | 2.2 ms | 4.2 ms | 6.5 ms | -5.0 ms | 9.6 ms | 5 | 0 | 5.7 ms |
| 10 | basyx | 124 | -0.5 ms | 3.6 ms | 5.0 ms | -5.8 ms | 5.9 ms | 67 | 376 | 6.9 ms |
| 10 | adapter | 500 | 5.7 ms | 9.1 ms | 10.0 ms | 1.0 ms | 10.6 ms | 0 | 0 | 6.9 ms |
| 20 | basyx | 116 | -4.8 ms | 1.5 ms | 4.0 ms | -13.5 ms | 4.8 ms | 103 | 384 | 9.9 ms |
| 20 | adapter | 500 | 132.4 ms | 176.6 ms | 178.4 ms | 1.6 ms | 179.5 ms | 0 | 0 | 9.9 ms |
| 50 | basyx | 112 | -75.1 ms | -16.6 ms | -8.9 ms | -97.2 ms | -7.1 ms | 112 | 388 | 79.2 ms |
| 50 | adapter | 500 | 184.3 ms | 290.3 ms | 300.4 ms | 1.6 ms | 302.2 ms | 0 | 0 | 79.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 56.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.0% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 55.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 56.6% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 21.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.0% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 69% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 56.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 22.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.1% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 29% of the measured latency; the remaining 4.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 58.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 20.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.5% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.5 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 132.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 130.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 60.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 1.9% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 19.9% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.0% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 184.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 183.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:27:31Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9870 | 359 | 359 | 0/141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0948% | 6/6328 | 387 | 387 | 0/113 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.9 ms | 10.9 ms | 0.0 ms | 21.5 ms | 0 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 1.4 ms | 3.3 ms | 6.6 ms | 0.0 ms | 20.4 ms | 0 | 0 | 4.1 ms |
| 1 | basyx | 500 | 6.0 ms | 6.9 ms | 10.3 ms | 1.5 ms | 13.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 2.8 ms | 6.5 ms | 0.0 ms | 9.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 252 | 5.6 ms | 6.0 ms | 6.1 ms | 0.0 ms | 9.6 ms | 0 | 248 | 4.6 ms |
| 2 | adapter | 500 | 1.6 ms | 3.4 ms | 5.3 ms | 0.0 ms | 6.7 ms | 0 | 0 | 4.6 ms |
| 5 | basyx | 114 | 2.2 ms | 4.2 ms | 8.2 ms | -17.5 ms | 10.5 ms | 12 | 386 | 5.8 ms |
| 5 | adapter | 500 | 2.2 ms | 4.6 ms | 8.4 ms | -17.0 ms | 11.9 ms | 8 | 0 | 5.8 ms |
| 10 | basyx | 141 | 0.0 ms | 3.5 ms | 4.7 ms | -6.3 ms | 6.1 ms | 67 | 359 | 6.4 ms |
| 10 | adapter | 500 | 9.0 ms | 13.1 ms | 14.3 ms | 1.0 ms | 15.3 ms | 0 | 0 | 6.4 ms |
| 20 | basyx | 114 | -5.0 ms | -0.5 ms | 2.3 ms | -12.7 ms | 3.1 ms | 109 | 386 | 10.4 ms |
| 20 | adapter | 500 | 144.4 ms | 201.8 ms | 204.5 ms | 1.6 ms | 206.2 ms | 0 | 0 | 10.4 ms |
| 50 | basyx | 113 | -73.9 ms | -29.4 ms | -17.1 ms | -103.7 ms | -13.5 ms | 113 | 387 | 76.2 ms |
| 50 | adapter | 500 | 194.0 ms | 290.4 ms | 298.6 ms | 1.6 ms | 301.4 ms | 0 | 0 | 76.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 55.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 24.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 18.1% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 55.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 24.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 56.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 1.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 22.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 17.4% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 21.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 17.9% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 2.2% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 21.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.9% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 9.0 ms — the decomposition accounts for about 18% of the measured latency; the remaining 7.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 58.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.9% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.5% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 144.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 142.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 60.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.8 ms | 1.5% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.3 ms | 19.8% |
| store | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 16.9% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 194.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 192.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

