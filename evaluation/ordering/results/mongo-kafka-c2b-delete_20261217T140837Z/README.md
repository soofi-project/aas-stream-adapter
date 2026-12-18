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

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:08:37Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33411 | 241 | 241 | 0/259 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0057% | 1/17578 | 312 | 312 | 0/188 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18721 | 306 | 306 | 0/194 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0214% | 4/18721 | 306 | 306 | 0/194 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0914% | 26/28441 | 261 | 261 | 0/239 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.5 ms | 8.0 ms | 9.1 ms | 4.9 ms | 21.6 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 0.7 ms | 1.4 ms | 2.0 ms | 0.1 ms | 21.0 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 6.0 ms | 6.4 ms | 6.6 ms | 4.8 ms | 10.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 0.3 ms | 10.4 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 259 | 5.8 ms | 6.3 ms | 6.5 ms | 2.9 ms | 8.2 ms | 0 | 241 | 1.6 ms |
| 2 | adapter | 500 | 0.7 ms | 1.2 ms | 2.2 ms | 0.1 ms | 8.2 ms | 0 | 0 | 1.6 ms |
| 5 | basyx | 188 | 5.0 ms | 6.0 ms | 9.9 ms | 1.6 ms | 10.5 ms | 0 | 312 | 1.7 ms |
| 5 | adapter | 500 | 1.1 ms | 2.2 ms | 4.9 ms | -1.9 ms | 12.7 ms | 2 | 0 | 1.7 ms |
| 10 | basyx | 194 | 4.0 ms | 5.8 ms | 6.2 ms | 0.1 ms | 8.6 ms | 0 | 306 | 1.7 ms |
| 10 | adapter | 500 | 1.5 ms | 2.8 ms | 3.4 ms | 0.1 ms | 3.8 ms | 0 | 0 | 1.7 ms |
| 20 | basyx | 194 | 2.3 ms | 5.6 ms | 35.3 ms | -0.5 ms | 41.2 ms | 2 | 306 | 1.7 ms |
| 20 | adapter | 500 | 10.9 ms | 17.6 ms | 18.8 ms | 0.2 ms | 24.4 ms | 0 | 0 | 1.7 ms |
| 50 | basyx | 239 | 3.1 ms | 61.8 ms | 72.2 ms | -0.9 ms | 73.5 ms | 13 | 261 | 2.0 ms |
| 50 | adapter | 500 | 31.5 ms | 37.1 ms | 40.7 ms | 0.3 ms | 41.6 ms | 0 | 0 | 2.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 9.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.9 ms | 1.2 ms | 52.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 36.2% |
| **pipeline** | 1000 | 0.8 ms | 1.6 ms | 2.4 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 0.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 10.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 51.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 35.8% |
| **pipeline** | 500 | 0.6 ms | 0.9 ms | 1.0 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.9% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.1 ms | 21.0% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 37.9% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 30.3% |
| **pipeline** | 500 | 0.7 ms | 1.3 ms | 2.0 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.1% |
| handoff | 500 | 0.3 ms | 0.8 ms | 0.9 ms | 28.7% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 33.4% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 28.3% |
| **pipeline** | 500 | 0.9 ms | 1.4 ms | 1.6 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 76% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.9% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.4% |
| handoff | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 29.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 31.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 27.7% |
| **pipeline** | 500 | 0.7 ms | 1.2 ms | 1.6 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 49% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 7.7% |
| handoff | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 38.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 27.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 24.7% |
| **pipeline** | 500 | 0.8 ms | 1.6 ms | 2.2 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 10.9 ms — the decomposition accounts for about 7% of the measured latency; the remaining 10.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.2% |
| handoff | 500 | 0.2 ms | 0.9 ms | 1.5 ms | 39.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 26.5% |
| store | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 24.6% |
| **pipeline** | 500 | 0.6 ms | 1.9 ms | 3.2 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 31.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 30.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:10:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/38503 | 222 | 222 | 0/278 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/16653 | 317 | 317 | 0/183 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/17955 | 310 | 310 | 0/190 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/17391 | 313 | 313 | 0/187 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0179% | 4/22366 | 288 | 288 | 0/212 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 6.0 ms | 6.3 ms | 4.6 ms | 15.4 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.5 ms | 0.6 ms | 0.9 ms | -0.0 ms | 15.2 ms | 1 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.6 ms | 5.8 ms | 5.9 ms | 4.6 ms | 17.6 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.5 ms | 0.6 ms | 0.9 ms | 0.2 ms | 9.6 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 278 | 5.4 ms | 5.6 ms | 5.7 ms | 3.5 ms | 17.0 ms | 0 | 222 | 1.4 ms |
| 2 | adapter | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 0.2 ms | 1.5 ms | 0 | 0 | 1.4 ms |
| 5 | basyx | 183 | 4.5 ms | 5.4 ms | 5.6 ms | 1.6 ms | 8.6 ms | 0 | 317 | 1.6 ms |
| 5 | adapter | 500 | 0.6 ms | 1.3 ms | 1.9 ms | 0.0 ms | 2.7 ms | 0 | 0 | 1.6 ms |
| 10 | basyx | 190 | 3.8 ms | 5.4 ms | 12.8 ms | 0.5 ms | 13.8 ms | 0 | 310 | 1.7 ms |
| 10 | adapter | 500 | 1.0 ms | 2.4 ms | 2.9 ms | 0.0 ms | 11.8 ms | 0 | 0 | 1.7 ms |
| 20 | basyx | 187 | 2.5 ms | 5.0 ms | 5.7 ms | -10.1 ms | 5.8 ms | 17 | 313 | 1.7 ms |
| 20 | adapter | 500 | 4.9 ms | 10.9 ms | 11.8 ms | -4.6 ms | 12.6 ms | 12 | 0 | 1.7 ms |
| 50 | basyx | 212 | 1.6 ms | 4.9 ms | 5.5 ms | -3.4 ms | 5.6 ms | 28 | 288 | 1.9 ms |
| 50 | adapter | 500 | 69.2 ms | 90.1 ms | 91.0 ms | 1.0 ms | 91.6 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.3% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 11.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 50.9% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 35.1% |
| **pipeline** | 1000 | 0.6 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.4 ms | 50.7% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 33.7% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.5 ms | 18.0% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 38.5% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 30.1% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for about 98% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.3% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 24.0% |
| publish | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 33.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.3% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.6 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.9% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.1% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 28.7% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 31.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 26.8% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 54% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.9% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 10.0% |
| handoff | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 35.4% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 28.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 24.3% |
| **pipeline** | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 4.9 ms — the decomposition accounts for about 12% of the measured latency; the remaining 4.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.8% |
| handoff | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 37.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 27.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 23.0% |
| **pipeline** | 500 | 0.6 ms | 1.3 ms | 1.7 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 69.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 68.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:13:16Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34453 | 237 | 237 | 0/263 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/27028 | 267 | 267 | 0/233 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0060% | 1/16653 | 317 | 317 | 0/183 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0052% | 1/19110 | 304 | 304 | 0/196 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.7 ms | 5.8 ms | 4.4 ms | 18.4 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.4 ms | 0.6 ms | 0.8 ms | 0.0 ms | 2.3 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.7 ms | 5.8 ms | 4.3 ms | 6.0 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 0.0 ms | 1.7 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 263 | 5.4 ms | 5.5 ms | 5.6 ms | 4.0 ms | 12.5 ms | 0 | 237 | 1.5 ms |
| 2 | adapter | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 0.1 ms | 13.5 ms | 0 | 0 | 1.5 ms |
| 5 | basyx | 209 | 4.4 ms | 5.4 ms | 5.5 ms | 0.5 ms | 5.5 ms | 0 | 291 | 1.5 ms |
| 5 | adapter | 500 | 0.6 ms | 1.1 ms | 1.7 ms | 0.0 ms | 2.6 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 233 | 3.2 ms | 5.5 ms | 13.8 ms | 0.4 ms | 16.7 ms | 0 | 267 | 1.5 ms |
| 10 | adapter | 500 | 0.5 ms | 1.6 ms | 2.3 ms | 0.1 ms | 13.0 ms | 0 | 0 | 1.5 ms |
| 20 | basyx | 183 | 2.8 ms | 5.3 ms | 5.6 ms | -1.0 ms | 5.8 ms | 5 | 317 | 1.6 ms |
| 20 | adapter | 500 | 2.9 ms | 5.2 ms | 6.1 ms | 0.1 ms | 6.7 ms | 0 | 0 | 1.6 ms |
| 50 | basyx | 196 | 2.0 ms | 4.9 ms | 5.5 ms | -11.2 ms | 5.6 ms | 14 | 304 | 1.8 ms |
| 50 | adapter | 500 | 57.4 ms | 76.1 ms | 78.5 ms | 1.6 ms | 78.7 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 49.3% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 34.7% |
| **pipeline** | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 13.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 49.3% |
| store | 500 | 0.2 ms | 0.2 ms | 0.4 ms | 33.7% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.6 ms | 18.5% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 37.3% |
| store | 500 | 0.2 ms | 0.2 ms | 0.4 ms | 30.4% |
| **pipeline** | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.9% |
| handoff | 500 | 0.1 ms | 0.4 ms | 0.5 ms | 22.6% |
| publish | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 34.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.8% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.6 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.5% |
| handoff | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 23.2% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 33.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 29.0% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 1.2 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for about 87% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 10.4% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 34.0% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 28.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 25.5% |
| **pipeline** | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 20% of the measured latency; the remaining 2.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.9% |
| handoff | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 37.8% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 27.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 23.7% |
| **pipeline** | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 57.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 56.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:15:35Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34453 | 237 | 237 | 0/263 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18528 | 307 | 307 | 0/193 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/27028 | 267 | 267 | 0/233 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0056% | 1/17766 | 311 | 311 | 0/189 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0157% | 3/19110 | 304 | 304 | 0/196 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 5.7 ms | 4.4 ms | 22.4 ms | 0 | 0 | 1.3 ms |
| 1 | adapter | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 0.1 ms | 1.0 ms | 0 | 0 | 1.3 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.5 ms | 20.7 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 0.4 ms | 0.5 ms | 0.8 ms | -0.1 ms | 1.8 ms | 1 | 0 | 1.5 ms |
| 2 | basyx | 263 | 5.4 ms | 5.5 ms | 5.6 ms | 3.6 ms | 5.6 ms | 0 | 237 | 1.5 ms |
| 2 | adapter | 500 | 0.5 ms | 0.9 ms | 1.2 ms | -0.2 ms | 4.0 ms | 2 | 0 | 1.5 ms |
| 5 | basyx | 193 | 4.4 ms | 5.4 ms | 5.4 ms | 1.6 ms | 5.4 ms | 0 | 307 | 1.5 ms |
| 5 | adapter | 500 | 0.7 ms | 1.4 ms | 1.8 ms | 0.1 ms | 2.0 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 233 | 3.4 ms | 5.4 ms | 20.3 ms | 0.2 ms | 22.4 ms | 0 | 267 | 1.5 ms |
| 10 | adapter | 500 | 0.6 ms | 1.7 ms | 21.7 ms | 0.1 ms | 22.8 ms | 0 | 0 | 1.5 ms |
| 20 | basyx | 189 | 2.9 ms | 5.1 ms | 5.6 ms | -0.7 ms | 5.6 ms | 6 | 311 | 1.6 ms |
| 20 | adapter | 500 | 1.8 ms | 3.8 ms | 5.0 ms | 0.0 ms | 5.8 ms | 0 | 0 | 1.6 ms |
| 50 | basyx | 196 | 1.9 ms | 5.2 ms | 5.7 ms | -1.7 ms | 5.9 ms | 21 | 304 | 1.8 ms |
| 50 | adapter | 500 | 93.1 ms | 130.2 ms | 135.1 ms | 1.2 ms | 135.1 ms | 0 | 0 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 49.5% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 34.5% |
| **pipeline** | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 13.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 49.5% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 34.3% |
| **pipeline** | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.6 ms | 19.7% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 37.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.4% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.9% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 10.9% |
| handoff | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 24.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 33.6% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 29.2% |
| **pipeline** | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 0.7 ms — the decomposition accounts for about 85% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.1% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 23.7% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 33.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 30.0% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.6 ms — the decomposition accounts for about 81% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 10.0% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 32.8% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 29.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 26.4% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 31% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 10.3% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 37.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 27.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 23.2% |
| **pipeline** | 500 | 0.5 ms | 1.0 ms | 1.7 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 93.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 92.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2b-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:17:53Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/36315 | 230 | 230 | 0/270 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/17578 | 312 | 312 | 0/188 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22155 | 289 | 289 | 0/211 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0060% | 1/16653 | 317 | 317 | 0/183 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0055% | 1/18145 | 309 | 309 | 0/191 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.7 ms | 4.4 ms | 16.5 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 0.2 ms | 16.4 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.7 ms | 5.8 ms | 4.5 ms | 8.1 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 0.0 ms | 1.0 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 270 | 5.4 ms | 5.6 ms | 5.7 ms | 3.5 ms | 5.9 ms | 0 | 230 | 1.5 ms |
| 2 | adapter | 500 | 0.4 ms | 0.8 ms | 1.0 ms | -0.2 ms | 1.9 ms | 3 | 0 | 1.5 ms |
| 5 | basyx | 188 | 4.6 ms | 5.4 ms | 5.4 ms | 2.4 ms | 20.3 ms | 0 | 312 | 1.6 ms |
| 5 | adapter | 500 | 0.6 ms | 1.1 ms | 1.4 ms | 0.1 ms | 1.8 ms | 0 | 0 | 1.6 ms |
| 10 | basyx | 211 | 3.5 ms | 5.2 ms | 5.6 ms | -0.5 ms | 5.8 ms | 1 | 289 | 1.5 ms |
| 10 | adapter | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 0.0 ms | 2.2 ms | 0 | 0 | 1.5 ms |
| 20 | basyx | 183 | 2.8 ms | 5.9 ms | 13.2 ms | -0.5 ms | 13.2 ms | 6 | 317 | 1.6 ms |
| 20 | adapter | 500 | 1.9 ms | 5.7 ms | 17.6 ms | 0.2 ms | 18.6 ms | 0 | 0 | 1.6 ms |
| 50 | basyx | 191 | 1.8 ms | 4.6 ms | 5.1 ms | -3.9 ms | 5.5 ms | 22 | 309 | 1.9 ms |
| 50 | adapter | 500 | 57.9 ms | 84.1 ms | 84.7 ms | 0.1 ms | 85.1 ms | 0 | 0 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 50.0% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 33.8% |
| **pipeline** | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.5% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 13.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 50.0% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 34.1% |
| **pipeline** | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.5 ms | 17.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 39.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 30.3% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.6% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 26.0% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 32.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.0% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.6 ms — the decomposition accounts for about 84% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.9% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 25.8% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 32.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.0% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.7 ms — the decomposition accounts for about 74% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 10.9% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 32.0% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 29.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 26.1% |
| **pipeline** | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 27% of the measured latency; the remaining 1.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.8% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 37.8% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 27.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 23.5% |
| **pipeline** | 500 | 0.6 ms | 1.0 ms | 1.4 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 57.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 57.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

