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

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:48:36Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37401 | 226 | 226 | 0/274 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/72771 | 118 | 118 | 0/382 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11628 | 347 | 347 | 0/153 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/25878 | 272 | 272 | 0/228 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0537% | 5/9316 | 363 | 363 | 0/137 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0869% | 6/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/741 | 461 | 461 | 0/39 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2780% | 39/14028 | 332 | 332 | 0/168 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/325 | 474 | 474 | 0/26 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 5.5 ms | 7.3 ms | -0.9 ms | 10.0 ms | 3 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.8 ms | 6.3 ms | -4.4 ms | 8.0 ms | 4 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.0 ms | 3.7 ms | 6.2 ms | -1.4 ms | 12.5 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.9 ms | 3.1 ms | 6.2 ms | -6.5 ms | 12.5 ms | 2 | 0 | 3.7 ms |
| 2 | basyx | 274 | 0.5 ms | 2.5 ms | 7.0 ms | -5.8 ms | 9.5 ms | 95 | 226 | 4.2 ms |
| 2 | adapter | 382 | 1.0 ms | 3.0 ms | 5.3 ms | -2.8 ms | 9.0 ms | 1 | 118 | 4.2 ms |
| 5 | basyx | 153 | -1.6 ms | 36.0 ms | 45.2 ms | -6.3 ms | 46.4 ms | 113 | 347 | 5.8 ms |
| 5 | adapter | 228 | 1.1 ms | 5.2 ms | 49.6 ms | -0.5 ms | 54.4 ms | 2 | 272 | 5.8 ms |
| 10 | basyx | 137 | -3.7 ms | 1.7 ms | 45.0 ms | -13.6 ms | 45.1 ms | 125 | 363 | 7.5 ms |
| 10 | adapter | 129 | 1.6 ms | 5.4 ms | 6.2 ms | 0.0 ms | 6.9 ms | 0 | 371 | 7.5 ms |
| 20 | basyx | 118 | -6.7 ms | 1.6 ms | 35.2 ms | -12.0 ms | 53.7 ms | 112 | 382 | 9.0 ms |
| 20 | adapter | 39 | 1.6 ms | 8.1 ms | 11.9 ms | 0.0 ms | 11.9 ms | 0 | 461 | 9.0 ms |
| 50 | basyx | 168 | -7.3 ms | 47.7 ms | 59.9 ms | -14.6 ms | 59.9 ms | 157 | 332 | 10.4 ms |
| 50 | adapter | 26 | 2.9 ms | 28.2 ms | 43.6 ms | -1.5 ms | 43.6 ms | 1 | 474 | 10.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 56.6% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.7 ms | 35.4% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 3.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 7.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 55.7% |
| store | 500 | 0.4 ms | 0.5 ms | 0.9 ms | 34.6% |
| **pipeline** | 500 | 1.1 ms | 1.5 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 500 | 0.0 ms | 1.4 ms | 1.7 ms | 13.6% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 46.3% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 32.1% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.3% |
| handoff | 500 | 0.7 ms | 1.5 ms | 44.0 ms | 29.0% |
| publish | 500 | 0.5 ms | 0.9 ms | 2.7 ms | 35.6% |
| store | 500 | 0.4 ms | 0.7 ms | 1.2 ms | 28.6% |
| **pipeline** | 500 | 1.6 ms | 3.2 ms | 50.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.4% |
| handoff | 500 | 0.8 ms | 1.4 ms | 1.9 ms | 35.5% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 30.8% |
| store | 500 | 0.5 ms | 0.7 ms | 1.3 ms | 27.0% |
| **pipeline** | 500 | 1.9 ms | 2.9 ms | 4.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.3% |
| handoff | 500 | 0.6 ms | 1.3 ms | 2.0 ms | 40.8% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 27.7% |
| store | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 25.0% |
| **pipeline** | 500 | 1.4 ms | 2.8 ms | 3.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.7% |
| handoff | 500 | 0.4 ms | 1.5 ms | 2.5 ms | 41.4% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.6 ms | 27.0% |
| store | 500 | 0.3 ms | 0.8 ms | 1.6 ms | 24.5% |
| **pipeline** | 500 | 1.1 ms | 3.3 ms | 6.0 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 37% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:50:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/43071 | 206 | 206 | 0/294 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91806 | 71 | 71 | 0/429 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8646 | 368 | 368 | 0/132 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0119% | 1/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0325% | 1/3081 | 421 | 421 | 0/79 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0849% | 5/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 239 | 0.0000% | 0/15 | 494 | 233 | 0/6 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.7 ms | 6.6 ms | -1.5 ms | 11.0 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 2.2 ms | 6.8 ms | -2.1 ms | 11.0 ms | 3 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 2.0 ms | 4.9 ms | -1.5 ms | 7.4 ms | 4 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 2.0 ms | 4.9 ms | -2.3 ms | 7.4 ms | 4 | 0 | 3.8 ms |
| 2 | basyx | 294 | -0.8 ms | 0.8 ms | 1.0 ms | -6.7 ms | 2.6 ms | 205 | 206 | 4.2 ms |
| 2 | adapter | 429 | 0.5 ms | 1.2 ms | 2.5 ms | -0.5 ms | 4.2 ms | 1 | 71 | 4.2 ms |
| 5 | basyx | 132 | -1.3 ms | 0.0 ms | 0.7 ms | -7.0 ms | 1.2 ms | 122 | 368 | 5.6 ms |
| 5 | adapter | 215 | 0.6 ms | 2.6 ms | 3.7 ms | 0.0 ms | 4.7 ms | 0 | 285 | 5.6 ms |
| 10 | basyx | 130 | -3.9 ms | 0.0 ms | 2.2 ms | -12.2 ms | 13.4 ms | 122 | 370 | 6.9 ms |
| 10 | adapter | 123 | 1.5 ms | 4.9 ms | 5.8 ms | 0.0 ms | 8.1 ms | 0 | 377 | 6.9 ms |
| 20 | basyx | 79 | -6.7 ms | -2.2 ms | -1.1 ms | -12.0 ms | -1.1 ms | 79 | 421 | 7.4 ms |
| 20 | adapter | 12 | 3.5 ms | 84.6 ms | 84.6 ms | 0.0 ms | 84.6 ms | 0 | 488 | 7.4 ms |
| 50 | basyx | 109 | -8.3 ms | -3.6 ms | -3.2 ms | -13.2 ms | 0.9 ms | 108 | 391 | 10.2 ms |
| 50 | adapter | 6 | 11.9 ms | 125.8 ms | 125.8 ms | 1.3 ms | 125.8 ms | 0 | 494 | 10.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 9.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 52.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 36.0% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 2.4 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 52.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 35.8% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 2.6 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.6% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.0 ms | 8.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 46.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 34.5% |
| **pipeline** | 500 | 0.8 ms | 1.5 ms | 2.1 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.3% |
| handoff | 500 | 0.5 ms | 1.0 ms | 2.2 ms | 28.7% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.6 ms | 34.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 29.1% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 3.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| handoff | 500 | 0.6 ms | 1.2 ms | 2.1 ms | 35.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.7 ms | 30.1% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 27.4% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.9 ms | 42.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 26.5% |
| store | 500 | 0.3 ms | 0.5 ms | 1.2 ms | 24.5% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 3.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 3.5 ms — the decomposition accounts for about 38% of the measured latency; the remaining 2.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 52.8% |
| reconstruct | 239 | 0.1 ms | 0.2 ms | 0.4 ms | 2.5% |
| handoff | 239 | 0.6 ms | 1.5 ms | 2.0 ms | 20.4% |
| publish | 239 | 0.4 ms | 0.9 ms | 1.5 ms | 12.8% |
| store | 239 | 0.3 ms | 0.8 ms | 1.2 ms | 11.5% |
| **pipeline** | 500 | 0.0 ms | 2.7 ms | 3.6 ms | 100% |

Pipeline p50 0.0 ms of end-to-end p50 11.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 11.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:53:15Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/42778 | 207 | 207 | 0/293 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/83028 | 92 | 92 | 0/408 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0915% | 6/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1638% | 10/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 273 | 0.0000% | 0/21 | 493 | 266 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 3.9 ms | 5.7 ms | -1.6 ms | 10.9 ms | 6 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 3.6 ms | 5.4 ms | -6.5 ms | 10.9 ms | 4 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 5.1 ms | -1.1 ms | 7.2 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 1.9 ms | 5.1 ms | -1.1 ms | 7.2 ms | 1 | 0 | 3.7 ms |
| 2 | basyx | 293 | -0.8 ms | 0.9 ms | 2.8 ms | -5.0 ms | 4.4 ms | 187 | 207 | 4.3 ms |
| 2 | adapter | 408 | 0.5 ms | 1.2 ms | 3.7 ms | -1.4 ms | 5.4 ms | 2 | 92 | 4.3 ms |
| 5 | basyx | 142 | -1.7 ms | -0.6 ms | 0.4 ms | -6.7 ms | 0.5 ms | 139 | 358 | 5.3 ms |
| 5 | adapter | 213 | 0.5 ms | 1.8 ms | 4.0 ms | -1.5 ms | 7.7 ms | 2 | 287 | 5.3 ms |
| 10 | basyx | 129 | -3.6 ms | -1.0 ms | -0.5 ms | -8.1 ms | 0.0 ms | 128 | 371 | 6.3 ms |
| 10 | adapter | 122 | 1.2 ms | 87.3 ms | 105.1 ms | -0.5 ms | 109.3 ms | 1 | 378 | 6.3 ms |
| 20 | basyx | 115 | -7.7 ms | -3.0 ms | 0.0 ms | -12.4 ms | 1.8 ms | 113 | 385 | 8.5 ms |
| 20 | adapter | 12 | 5.0 ms | 51.7 ms | 51.7 ms | 0.0 ms | 51.7 ms | 0 | 488 | 8.5 ms |
| 50 | basyx | 111 | -7.5 ms | 0.0 ms | 1.1 ms | -16.5 ms | 2.1 ms | 105 | 389 | 9.7 ms |
| 50 | adapter | 7 | 17.7 ms | 117.8 ms | 117.8 ms | 0.9 ms | 117.8 ms | 0 | 493 | 9.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 9.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 49.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 38.6% |
| **pipeline** | 1000 | 0.7 ms | 1.1 ms | 1.8 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 49.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 38.2% |
| **pipeline** | 500 | 0.8 ms | 1.0 ms | 1.4 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 8.1% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.1 ms | 10.6% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 43.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 35.7% |
| **pipeline** | 500 | 0.8 ms | 1.6 ms | 2.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.5% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.0 ms | 28.3% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 34.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 29.5% |
| **pipeline** | 500 | 1.2 ms | 1.7 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 35.4% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 30.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.2% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.5% |
| handoff | 500 | 0.6 ms | 1.3 ms | 1.8 ms | 42.4% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 26.5% |
| store | 500 | 0.4 ms | 0.6 ms | 1.1 ms | 24.5% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 5.0 ms — the decomposition accounts for about 32% of the measured latency; the remaining 3.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 46.0% |
| reconstruct | 273 | 0.1 ms | 0.1 ms | 0.2 ms | 2.9% |
| handoff | 273 | 0.5 ms | 1.5 ms | 2.4 ms | 23.4% |
| publish | 273 | 0.3 ms | 0.9 ms | 1.4 ms | 14.4% |
| store | 273 | 0.3 ms | 0.7 ms | 2.3 ms | 13.4% |
| **pipeline** | 500 | 0.9 ms | 2.7 ms | 3.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 17.7 ms — the decomposition accounts for about 5% of the measured latency; the remaining 16.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:55:32Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/46971 | 193 | 193 | 0/307 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/97461 | 58 | 58 | 0/442 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0104% | 1/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/3655 | 414 | 414 | 0/86 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0865% | 5/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/15 | 494 | 494 | 0/6 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.5 ms | 5.2 ms | -1.5 ms | 11.9 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 1.5 ms | 5.0 ms | -1.5 ms | 10.2 ms | 2 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 4.6 ms | 6.0 ms | -1.7 ms | 6.7 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.5 ms | 4.5 ms | 5.5 ms | -4.5 ms | 6.7 ms | 2 | 0 | 3.6 ms |
| 2 | basyx | 307 | -1.1 ms | 0.6 ms | 1.5 ms | -5.7 ms | 5.5 ms | 233 | 193 | 4.2 ms |
| 2 | adapter | 442 | 0.5 ms | 1.3 ms | 3.6 ms | 0.0 ms | 5.5 ms | 0 | 58 | 4.2 ms |
| 5 | basyx | 139 | -1.6 ms | -0.5 ms | 0.5 ms | -5.8 ms | 0.5 ms | 134 | 361 | 5.4 ms |
| 5 | adapter | 215 | 0.5 ms | 2.0 ms | 3.4 ms | -1.0 ms | 4.2 ms | 1 | 285 | 5.4 ms |
| 10 | basyx | 127 | -3.6 ms | -1.0 ms | -0.5 ms | -13.2 ms | 0.0 ms | 126 | 373 | 6.2 ms |
| 10 | adapter | 123 | 1.0 ms | 4.0 ms | 5.8 ms | 0.0 ms | 5.8 ms | 0 | 377 | 6.2 ms |
| 20 | basyx | 86 | -6.0 ms | -1.9 ms | 1.0 ms | -13.5 ms | 1.0 ms | 85 | 414 | 7.2 ms |
| 20 | adapter | 12 | 2.1 ms | 84.8 ms | 84.8 ms | 0.0 ms | 84.8 ms | 0 | 488 | 7.2 ms |
| 50 | basyx | 108 | -9.6 ms | -4.4 ms | -3.8 ms | -37.2 ms | -3.8 ms | 108 | 392 | 10.6 ms |
| 50 | adapter | 6 | 7.4 ms | 106.1 ms | 106.1 ms | -0.6 ms | 106.1 ms | 1 | 494 | 10.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 48.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 38.7% |
| **pipeline** | 1000 | 0.7 ms | 1.0 ms | 1.6 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 49.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 38.4% |
| **pipeline** | 500 | 0.7 ms | 1.0 ms | 1.7 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.0% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.9 ms | 6.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 44.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 37.0% |
| **pipeline** | 500 | 0.7 ms | 1.4 ms | 1.8 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.5% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 28.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 30.4% |
| **pipeline** | 500 | 1.2 ms | 1.8 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.0% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 34.9% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 30.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.5% |
| **pipeline** | 500 | 1.2 ms | 1.8 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 2.1 ms | 42.4% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.5 ms | 26.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 24.4% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 3.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 60% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| handoff | 500 | 0.4 ms | 1.2 ms | 2.0 ms | 42.5% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 26.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 24.2% |
| **pipeline** | 500 | 1.0 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 7.4 ms — the decomposition accounts for about 14% of the measured latency; the remaining 6.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-07T19:57:49Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/46360 | 195 | 195 | 0/305 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/107416 | 36 | 36 | 0/464 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22155 | 289 | 289 | 0/211 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0125% | 1/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0802% | 3/3741 | 413 | 413 | 0/87 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0984% | 8/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 274 | 0.0000% | 0/21 | 493 | 267 | 0/7 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.6 ms | 5.2 ms | 6.6 ms | -1.1 ms | 12.3 ms | 5 | 0 | 3.4 ms |
| 1 | adapter | 1000 | 0.6 ms | 5.1 ms | 6.8 ms | -4.3 ms | 12.3 ms | 6 | 0 | 3.4 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 5.4 ms | -0.5 ms | 8.0 ms | 1 | 0 | 4.1 ms |
| 1 | adapter | 500 | 0.5 ms | 2.1 ms | 5.1 ms | -2.2 ms | 7.8 ms | 1 | 0 | 4.1 ms |
| 2 | basyx | 305 | -0.9 ms | 0.5 ms | 0.8 ms | -5.3 ms | 2.3 ms | 261 | 195 | 4.1 ms |
| 2 | adapter | 464 | 0.5 ms | 2.6 ms | 3.6 ms | -1.5 ms | 4.5 ms | 1 | 36 | 4.1 ms |
| 5 | basyx | 138 | -1.3 ms | -0.5 ms | 0.0 ms | -6.1 ms | 1.0 ms | 134 | 362 | 5.4 ms |
| 5 | adapter | 211 | 0.5 ms | 2.2 ms | 3.7 ms | -1.6 ms | 5.2 ms | 1 | 289 | 5.4 ms |
| 10 | basyx | 127 | -3.6 ms | -0.6 ms | 0.5 ms | -9.8 ms | 0.8 ms | 124 | 373 | 6.2 ms |
| 10 | adapter | 122 | 0.8 ms | 3.2 ms | 4.3 ms | 0.0 ms | 5.8 ms | 0 | 378 | 6.2 ms |
| 20 | basyx | 87 | -6.0 ms | -2.9 ms | 1.2 ms | -12.4 ms | 1.2 ms | 86 | 413 | 7.8 ms |
| 20 | adapter | 14 | 4.7 ms | 73.6 ms | 73.6 ms | 0.5 ms | 73.6 ms | 0 | 486 | 7.8 ms |
| 50 | basyx | 128 | -8.4 ms | -4.2 ms | -3.2 ms | -12.1 ms | -1.7 ms | 128 | 372 | 9.3 ms |
| 50 | adapter | 7 | 24.6 ms | 105.0 ms | 105.0 ms | 0.0 ms | 105.0 ms | 0 | 493 | 9.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 49.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 37.9% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.4 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 48.4% |
| store | 500 | 0.3 ms | 0.4 ms | 1.7 ms | 39.4% |
| **pipeline** | 500 | 0.7 ms | 1.0 ms | 2.1 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.1% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.8 ms | 4.3% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 46.2% |
| store | 500 | 0.3 ms | 0.4 ms | 1.3 ms | 37.9% |
| **pipeline** | 500 | 0.7 ms | 1.3 ms | 1.7 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.5% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 28.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 1.5 ms | 33.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 30.1% |
| **pipeline** | 500 | 1.2 ms | 1.8 ms | 2.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.1% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 34.8% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 29.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.9% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 2.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 0.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.7 ms | 42.3% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 26.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 24.7% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 3.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 4.7 ms — the decomposition accounts for about 28% of the measured latency; the remaining 3.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 45.8% |
| reconstruct | 274 | 0.1 ms | 0.2 ms | 0.4 ms | 3.1% |
| handoff | 274 | 0.5 ms | 1.2 ms | 1.6 ms | 23.2% |
| publish | 274 | 0.3 ms | 0.7 ms | 1.1 ms | 14.7% |
| store | 274 | 0.3 ms | 0.6 ms | 1.3 ms | 13.1% |
| **pipeline** | 500 | 0.9 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 24.6 ms — the decomposition accounts for about 4% of the measured latency; the remaining 23.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

