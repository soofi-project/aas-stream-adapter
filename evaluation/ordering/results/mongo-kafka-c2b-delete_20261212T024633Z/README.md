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

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T02:46:33Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0275% | 2/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0147% | 1/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2684% | 25/9316 | 363 | 363 | 0/137 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.1 ms | 13.1 ms | 15.8 ms | 0.5 ms | 23.2 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.2 ms | 7.2 ms | 9.0 ms | 0.0 ms | 13.0 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.6 ms | 10.8 ms | 12.5 ms | 1.3 ms | 15.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.0 ms | 5.5 ms | 7.6 ms | 0.0 ms | 9.2 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 254 | 6.4 ms | 7.3 ms | 13.1 ms | 0.0 ms | 13.8 ms | 0 | 246 | 4.0 ms |
| 2 | adapter | 500 | 1.3 ms | 2.2 ms | 7.9 ms | 0.0 ms | 9.2 ms | 0 | 0 | 4.0 ms |
| 5 | basyx | 104 | 4.5 ms | 5.6 ms | 15.3 ms | 0.0 ms | 45.2 ms | 0 | 396 | 5.6 ms |
| 5 | adapter | 500 | 1.7 ms | 45.7 ms | 117.0 ms | 0.0 ms | 133.4 ms | 0 | 0 | 5.6 ms |
| 10 | basyx | 121 | 1.7 ms | 19.2 ms | 40.6 ms | -3.7 ms | 46.2 ms | 26 | 379 | 6.2 ms |
| 10 | adapter | 500 | 2.6 ms | 40.8 ms | 49.9 ms | 0.0 ms | 53.1 ms | 0 | 0 | 6.2 ms |
| 20 | basyx | 117 | -1.1 ms | 8.9 ms | 22.4 ms | -8.3 ms | 28.0 ms | 65 | 383 | 7.8 ms |
| 20 | adapter | 500 | 79.2 ms | 122.8 ms | 126.3 ms | 0.0 ms | 128.5 ms | 0 | 0 | 7.8 ms |
| 50 | basyx | 137 | -5.2 ms | 42.6 ms | 46.7 ms | -14.5 ms | 46.7 ms | 119 | 363 | 9.7 ms |
| 50 | adapter | 500 | 47.8 ms | 137.5 ms | 144.4 ms | 0.5 ms | 150.1 ms | 0 | 0 | 9.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.6 ms | 55.9% |
| store | 1000 | 0.5 ms | 0.9 ms | 1.2 ms | 36.0% |
| **pipeline** | 1000 | 1.4 ms | 2.3 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 7.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.0 ms | 54.3% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 36.3% |
| **pipeline** | 500 | 1.2 ms | 1.5 ms | 1.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.0% |
| handoff | 500 | 0.0 ms | 1.4 ms | 1.6 ms | 28.3% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 38.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 26.7% |
| **pipeline** | 500 | 1.5 ms | 2.2 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 5.4% |
| handoff | 500 | 0.5 ms | 1.3 ms | 1.7 ms | 32.9% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 33.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 27.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 16.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 76% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.6 ms | 1.4 ms | 2.0 ms | 34.9% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 31.6% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 26.5% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 25.4 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 57% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.1% |
| handoff | 500 | 0.7 ms | 1.3 ms | 1.7 ms | 42.3% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 27.1% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 24.2% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 11.4 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 79.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 77.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| handoff | 500 | 0.4 ms | 1.3 ms | 1.9 ms | 41.7% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.1 ms | 26.8% |
| store | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 24.5% |
| **pipeline** | 500 | 1.0 ms | 2.8 ms | 3.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 47.8 ms — the decomposition accounts for about 2% of the measured latency; the remaining 46.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T02:49:04Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0539% | 3/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2250% | 18/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.3 ms | 11.4 ms | 13.3 ms | 0.5 ms | 16.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 6.0 ms | 7.6 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.2 ms | 11.0 ms | 12.6 ms | 0.0 ms | 14.4 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 0.5 ms | 5.7 ms | 6.9 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 252 | 6.0 ms | 9.4 ms | 10.8 ms | 0.0 ms | 11.5 ms | 0 | 248 | 4.1 ms |
| 2 | adapter | 500 | 0.9 ms | 4.1 ms | 5.8 ms | 0.0 ms | 7.6 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 108 | 4.0 ms | 5.0 ms | 5.5 ms | -4.3 ms | 9.1 ms | 2 | 392 | 5.9 ms |
| 5 | adapter | 500 | 1.1 ms | 2.0 ms | 6.3 ms | 0.0 ms | 7.9 ms | 0 | 0 | 5.9 ms |
| 10 | basyx | 129 | 1.6 ms | 5.5 ms | 6.7 ms | -5.7 ms | 7.9 ms | 37 | 371 | 6.0 ms |
| 10 | adapter | 500 | 1.7 ms | 3.9 ms | 5.1 ms | 0.0 ms | 5.7 ms | 0 | 0 | 6.0 ms |
| 20 | basyx | 106 | -1.1 ms | 4.2 ms | 6.0 ms | -7.2 ms | 7.0 ms | 61 | 394 | 7.0 ms |
| 20 | adapter | 500 | 8.1 ms | 16.2 ms | 20.3 ms | 0.0 ms | 22.0 ms | 0 | 0 | 7.0 ms |
| 50 | basyx | 127 | -4.9 ms | 0.5 ms | 3.7 ms | -20.6 ms | 6.4 ms | 119 | 373 | 9.5 ms |
| 50 | adapter | 500 | 142.3 ms | 164.6 ms | 167.4 ms | 0.5 ms | 169.2 ms | 0 | 0 | 9.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 8.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 52.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 35.7% |
| **pipeline** | 1000 | 0.9 ms | 1.2 ms | 1.3 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 52.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 35.7% |
| **pipeline** | 500 | 0.9 ms | 1.2 ms | 1.4 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.6% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.2 ms | 27.3% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 37.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.2% |
| **pipeline** | 500 | 1.0 ms | 1.7 ms | 2.1 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.8% |
| handoff | 500 | 0.4 ms | 0.9 ms | 1.0 ms | 30.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.8% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.1% |
| handoff | 500 | 0.5 ms | 1.1 ms | 1.3 ms | 33.0% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 32.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.3% |
| **pipeline** | 500 | 1.2 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 71% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.4% |
| handoff | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 39.7% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 27.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 25.9% |
| **pipeline** | 500 | 1.4 ms | 2.1 ms | 2.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 8.1 ms — the decomposition accounts for about 17% of the measured latency; the remaining 6.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.5 ms | 1.2 ms | 1.6 ms | 42.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 25.7% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 24.8% |
| **pipeline** | 500 | 1.1 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 142.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 141.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T02:51:31Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0131% | 1/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1385% | 8/5778 | 392 | 392 | 0/108 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.8 ms | 10.4 ms | 12.0 ms | 0.5 ms | 14.8 ms | 0 | 0 | 3.5 ms |
| 1 | adapter | 1000 | 0.6 ms | 5.9 ms | 7.5 ms | -4.5 ms | 10.8 ms | 1 | 0 | 3.5 ms |
| 1 | basyx | 500 | 5.9 ms | 10.3 ms | 11.9 ms | 0.0 ms | 13.2 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 5.4 ms | 6.7 ms | 0.0 ms | 7.5 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.9 ms | 6.4 ms | 13.0 ms | 0.5 ms | 14.6 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 500 | 0.5 ms | 1.8 ms | 7.3 ms | 0.0 ms | 10.5 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 107 | 4.2 ms | 4.9 ms | 5.8 ms | -3.8 ms | 10.8 ms | 2 | 393 | 5.3 ms |
| 5 | adapter | 500 | 1.0 ms | 1.8 ms | 4.2 ms | 0.0 ms | 7.4 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 115 | 0.5 ms | 4.8 ms | 7.4 ms | -3.9 ms | 7.9 ms | 31 | 385 | 5.9 ms |
| 10 | adapter | 500 | 1.9 ms | 83.2 ms | 108.9 ms | 0.0 ms | 114.2 ms | 0 | 0 | 5.9 ms |
| 20 | basyx | 124 | -2.1 ms | 3.1 ms | 4.8 ms | -6.9 ms | 6.4 ms | 82 | 376 | 6.8 ms |
| 20 | adapter | 500 | 5.7 ms | 9.6 ms | 11.1 ms | 0.0 ms | 12.2 ms | 0 | 0 | 6.8 ms |
| 50 | basyx | 108 | -4.4 ms | 1.5 ms | 3.6 ms | -12.1 ms | 5.5 ms | 93 | 392 | 8.9 ms |
| 50 | adapter | 500 | 117.3 ms | 138.4 ms | 141.5 ms | 1.0 ms | 142.9 ms | 0 | 0 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 51.1% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 37.0% |
| **pipeline** | 1000 | 0.9 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 50.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 36.8% |
| **pipeline** | 500 | 0.9 ms | 1.1 ms | 1.2 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.6% |
| handoff | 500 | 0.0 ms | 1.0 ms | 1.2 ms | 27.0% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 37.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.8% |
| **pipeline** | 500 | 1.0 ms | 1.6 ms | 2.2 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.7% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 30.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 27.9% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.3% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 33.2% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 31.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.6% |
| **pipeline** | 500 | 1.1 ms | 1.9 ms | 2.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 60% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.5% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 38.6% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 28.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 26.3% |
| **pipeline** | 500 | 1.3 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 5.7 ms — the decomposition accounts for about 23% of the measured latency; the remaining 4.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.4 ms | 1.1 ms | 1.4 ms | 42.2% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 26.1% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 24.6% |
| **pipeline** | 500 | 1.0 ms | 2.3 ms | 2.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 117.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 116.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T02:53:58Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0129% | 1/7750 | 375 | 375 | 0/125 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0705% | 4/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.9 ms | 11.8 ms | 0.0 ms | 16.5 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 0.5 ms | 4.7 ms | 6.6 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.0 ms | 9.9 ms | 12.9 ms | 0.5 ms | 16.2 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 0.5 ms | 4.3 ms | 7.0 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 251 | 5.9 ms | 6.2 ms | 6.4 ms | 0.0 ms | 9.9 ms | 0 | 249 | 4.2 ms |
| 2 | adapter | 500 | 0.5 ms | 1.4 ms | 3.9 ms | 0.0 ms | 7.7 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 111 | 4.2 ms | 5.0 ms | 5.6 ms | -1.6 ms | 5.8 ms | 5 | 389 | 5.3 ms |
| 5 | adapter | 500 | 1.0 ms | 1.9 ms | 4.1 ms | 0.0 ms | 8.1 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 121 | 0.6 ms | 4.8 ms | 5.7 ms | -11.5 ms | 6.1 ms | 30 | 379 | 6.0 ms |
| 10 | adapter | 500 | 1.6 ms | 3.8 ms | 5.0 ms | 0.0 ms | 5.9 ms | 0 | 0 | 6.0 ms |
| 20 | basyx | 125 | -0.6 ms | 3.5 ms | 4.1 ms | -7.5 ms | 4.6 ms | 70 | 375 | 7.0 ms |
| 20 | adapter | 500 | 14.9 ms | 21.5 ms | 23.2 ms | 0.5 ms | 25.5 ms | 0 | 0 | 7.0 ms |
| 50 | basyx | 107 | -4.2 ms | 1.7 ms | 3.1 ms | -11.2 ms | 6.5 ms | 94 | 393 | 9.2 ms |
| 50 | adapter | 500 | 118.5 ms | 140.9 ms | 142.7 ms | 0.5 ms | 143.5 ms | 0 | 0 | 9.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 51.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 36.6% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 51.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 36.8% |
| **pipeline** | 500 | 0.8 ms | 1.1 ms | 1.3 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.1 ms | 27.0% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 36.8% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 27.7% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.7% |
| handoff | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 29.7% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 33.5% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.6% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.1% |
| handoff | 500 | 0.5 ms | 1.1 ms | 1.3 ms | 32.8% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 31.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 27.5% |
| **pipeline** | 500 | 1.1 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 72% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.4% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 41.2% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 27.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 25.1% |
| **pipeline** | 500 | 1.3 ms | 2.0 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 14.9 ms — the decomposition accounts for about 9% of the measured latency; the remaining 13.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.8% |
| handoff | 500 | 0.4 ms | 1.0 ms | 1.4 ms | 42.2% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 26.2% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 24.5% |
| **pipeline** | 500 | 1.0 ms | 2.3 ms | 2.9 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 118.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 117.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-12T02:56:25Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5151 | 398 | 398 | 0/102 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0096% | 1/10440 | 355 | 355 | 0/145 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0127% | 1/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2015% | 11/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 10.5 ms | 12.1 ms | 0.5 ms | 13.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 5.1 ms | 7.0 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 5.9 ms | 10.4 ms | 12.4 ms | 0.5 ms | 13.9 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.5 ms | 5.5 ms | 6.7 ms | 0.0 ms | 8.5 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 252 | 5.5 ms | 6.9 ms | 10.7 ms | 1.0 ms | 13.3 ms | 0 | 248 | 3.7 ms |
| 2 | adapter | 500 | 0.5 ms | 5.2 ms | 6.5 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.7 ms |
| 5 | basyx | 102 | 4.2 ms | 5.0 ms | 7.2 ms | 0.0 ms | 10.2 ms | 0 | 398 | 5.3 ms |
| 5 | adapter | 500 | 1.0 ms | 2.0 ms | 3.7 ms | 0.0 ms | 7.1 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 145 | 0.0 ms | 4.8 ms | 6.5 ms | -6.6 ms | 6.6 ms | 42 | 355 | 5.6 ms |
| 10 | adapter | 500 | 1.5 ms | 3.2 ms | 4.2 ms | 0.0 ms | 5.9 ms | 0 | 0 | 5.6 ms |
| 20 | basyx | 126 | -2.4 ms | 2.9 ms | 4.2 ms | -7.7 ms | 4.6 ms | 83 | 374 | 6.9 ms |
| 20 | adapter | 500 | 7.0 ms | 11.0 ms | 12.2 ms | 0.0 ms | 13.8 ms | 0 | 0 | 6.9 ms |
| 50 | basyx | 105 | -4.8 ms | 1.5 ms | 2.5 ms | -11.2 ms | 2.6 ms | 88 | 395 | 9.4 ms |
| 50 | adapter | 500 | 118.5 ms | 150.4 ms | 152.9 ms | 0.5 ms | 153.7 ms | 0 | 0 | 9.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 51.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 36.6% |
| **pipeline** | 1000 | 0.8 ms | 1.1 ms | 1.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 50.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 37.3% |
| **pipeline** | 500 | 0.8 ms | 1.0 ms | 1.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 6.8% |
| handoff | 500 | 0.0 ms | 0.8 ms | 0.9 ms | 26.5% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 36.6% |
| store | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 28.3% |
| **pipeline** | 500 | 0.9 ms | 1.4 ms | 1.7 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.7% |
| handoff | 500 | 0.4 ms | 0.8 ms | 0.9 ms | 30.6% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 33.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 28.0% |
| **pipeline** | 500 | 1.0 ms | 1.5 ms | 1.7 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.4% |
| handoff | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 31.6% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 32.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 28.2% |
| **pipeline** | 500 | 1.1 ms | 1.8 ms | 2.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 76% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.6% |
| handoff | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 39.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 28.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 25.9% |
| **pipeline** | 500 | 1.2 ms | 1.9 ms | 2.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 7.0 ms — the decomposition accounts for about 17% of the measured latency; the remaining 5.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.8% |
| handoff | 500 | 0.4 ms | 1.2 ms | 1.6 ms | 42.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 26.2% |
| store | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 24.5% |
| **pipeline** | 500 | 1.0 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 118.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 117.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

