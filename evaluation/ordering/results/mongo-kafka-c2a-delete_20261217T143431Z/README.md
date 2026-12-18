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

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:34:31Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34980 | 235 | 235 | 0/265 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/49455 | 185 | 185 | 0/315 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/13861 | 333 | 333 | 0/167 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0063% | 1/15753 | 322 | 322 | 0/178 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/12246 | 343 | 343 | 0/157 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0052% | 1/19306 | 303 | 303 | 0/197 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/1378 | 447 | 447 | 0/53 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1069% | 33/30876 | 251 | 251 | 0/249 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/253 | 477 | 477 | 0/23 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.6 ms | 7.9 ms | 8.9 ms | 4.9 ms | 18.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 0.8 ms | 1.5 ms | 2.0 ms | 0.1 ms | 4.8 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 6.0 ms | 6.5 ms | 7.2 ms | 4.3 ms | 25.5 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 0.6 ms | 0.9 ms | 1.0 ms | -1.0 ms | 2.1 ms | 1 | 0 | 1.5 ms |
| 2 | basyx | 265 | 5.8 ms | 6.2 ms | 8.7 ms | 3.4 ms | 9.7 ms | 0 | 235 | 1.5 ms |
| 2 | adapter | 315 | 0.6 ms | 0.9 ms | 1.1 ms | 0.2 ms | 1.6 ms | 0 | 185 | 1.5 ms |
| 5 | basyx | 167 | 5.0 ms | 6.0 ms | 7.9 ms | 1.0 ms | 11.6 ms | 0 | 333 | 1.7 ms |
| 5 | adapter | 209 | 1.0 ms | 93.3 ms | 108.8 ms | -0.1 ms | 118.7 ms | 1 | 291 | 1.7 ms |
| 10 | basyx | 178 | 4.2 ms | 5.6 ms | 6.2 ms | 0.0 ms | 6.2 ms | 0 | 322 | 1.7 ms |
| 10 | adapter | 157 | 0.7 ms | 1.9 ms | 2.6 ms | -0.3 ms | 3.0 ms | 1 | 343 | 1.7 ms |
| 20 | basyx | 197 | 2.4 ms | 7.3 ms | 45.8 ms | -1.5 ms | 46.5 ms | 8 | 303 | 1.7 ms |
| 20 | adapter | 53 | 1.9 ms | 15.1 ms | 19.1 ms | 0.4 ms | 19.1 ms | 0 | 447 | 1.7 ms |
| 50 | basyx | 249 | 2.8 ms | 26.4 ms | 66.1 ms | -0.7 ms | 66.7 ms | 12 | 251 | 1.9 ms |
| 50 | adapter | 23 | 12.9 ms | 54.0 ms | 54.1 ms | 0.3 ms | 54.1 ms | 0 | 477 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 1.9% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 8.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.3 ms | 53.3% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 36.5% |
| **pipeline** | 1000 | 0.9 ms | 1.7 ms | 2.3 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 0.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 52.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 35.9% |
| **pipeline** | 500 | 0.7 ms | 0.9 ms | 1.1 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 9.9% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.8 ms | 20.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 38.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 28.2% |
| **pipeline** | 500 | 0.6 ms | 1.1 ms | 1.4 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 0.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.2% |
| handoff | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 29.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 32.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 28.1% |
| **pipeline** | 500 | 0.8 ms | 1.3 ms | 1.6 ms | 100% |

Pipeline p50 0.8 ms of end-to-end p50 1.0 ms — the decomposition accounts for about 78% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.9% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 10.1% |
| handoff | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 30.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 31.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 26.2% |
| **pipeline** | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 0.7 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 8.4% |
| handoff | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 37.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 27.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 24.4% |
| **pipeline** | 500 | 0.7 ms | 1.4 ms | 1.9 ms | 100% |

Pipeline p50 0.7 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 39% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 9.1% |
| handoff | 500 | 0.2 ms | 0.8 ms | 1.3 ms | 38.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 27.0% |
| store | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 23.9% |
| **pipeline** | 500 | 0.6 ms | 1.8 ms | 2.9 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 12.9 ms — the decomposition accounts for about 5% of the measured latency; the remaining 12.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:36:53Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/38226 | 223 | 223 | 0/277 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/54285 | 170 | 170 | 0/330 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18528 | 307 | 307 | 0/193 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/30135 | 254 | 254 | 0/246 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18721 | 306 | 306 | 0/194 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/19306 | 303 | 303 | 0/197 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0105% | 2/19110 | 304 | 304 | 0/196 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/903 | 457 | 457 | 0/43 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0188% | 4/21321 | 293 | 293 | 0/207 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 499 | 0.0000% | 0/378 | 472 | 471 | 0/28 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 5.9 ms | 6.1 ms | 4.5 ms | 10.0 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.5 ms | 0.7 ms | 1.0 ms | 0.2 ms | 1.3 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.6 ms | 5.8 ms | 6.0 ms | 4.6 ms | 10.7 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 0.1 ms | 1.4 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 277 | 5.4 ms | 5.6 ms | 5.7 ms | 3.6 ms | 17.5 ms | 0 | 223 | 1.5 ms |
| 2 | adapter | 330 | 0.5 ms | 0.7 ms | 1.1 ms | 0.3 ms | 1.2 ms | 0 | 170 | 1.5 ms |
| 5 | basyx | 193 | 4.6 ms | 5.5 ms | 5.6 ms | 1.5 ms | 7.7 ms | 0 | 307 | 1.6 ms |
| 5 | adapter | 246 | 0.4 ms | 1.1 ms | 1.3 ms | 0.1 ms | 1.7 ms | 0 | 254 | 1.6 ms |
| 10 | basyx | 194 | 3.7 ms | 5.3 ms | 5.7 ms | 0.1 ms | 6.0 ms | 0 | 306 | 1.6 ms |
| 10 | adapter | 197 | 0.5 ms | 1.7 ms | 2.3 ms | 0.1 ms | 2.4 ms | 0 | 303 | 1.6 ms |
| 20 | basyx | 196 | 2.5 ms | 5.7 ms | 11.3 ms | -0.6 ms | 12.2 ms | 7 | 304 | 1.7 ms |
| 20 | adapter | 43 | 1.4 ms | 5.1 ms | 22.8 ms | -0.7 ms | 22.8 ms | 1 | 457 | 1.7 ms |
| 50 | basyx | 207 | 1.9 ms | 5.2 ms | 7.4 ms | -2.5 ms | 37.0 ms | 8 | 293 | 1.9 ms |
| 50 | adapter | 28 | 26.9 ms | 69.3 ms | 77.0 ms | 1.4 ms | 77.0 ms | 0 | 472 | 1.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 49.8% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 34.0% |
| **pipeline** | 1000 | 0.5 ms | 0.6 ms | 0.9 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.3 ms | 0.3 ms | 0.4 ms | 50.0% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 34.2% |
| **pipeline** | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.6 ms | 18.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 38.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 29.1% |
| **pipeline** | 500 | 0.5 ms | 0.9 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.4% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 23.9% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 33.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.0% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.0% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 26.7% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 32.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 27.0% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 10.2% |
| handoff | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 36.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 28.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 23.8% |
| **pipeline** | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 42% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 499 | 0.1 ms | 0.1 ms | 0.2 ms | 10.2% |
| handoff | 499 | 0.2 ms | 0.6 ms | 0.9 ms | 37.3% |
| publish | 499 | 0.2 ms | 0.4 ms | 0.7 ms | 27.7% |
| store | 499 | 0.1 ms | 0.3 ms | 0.7 ms | 22.8% |
| **pipeline** | 500 | 0.6 ms | 1.3 ms | 1.8 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 26.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 26.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:39:11Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/53956 | 171 | 171 | 0/329 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23436 | 283 | 283 | 0/217 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/32131 | 246 | 246 | 0/254 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0123% | 2/16290 | 319 | 319 | 0/181 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/703 | 462 | 462 | 0/38 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0114% | 2/17578 | 312 | 312 | 0/188 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 418 | 0.0000% | 0/406 | 471 | 389 | 0/29 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.8 ms | 5.9 ms | 4.5 ms | 15.9 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.5 ms | 0.6 ms | 0.9 ms | 0.0 ms | 2.4 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.8 ms | 4.5 ms | 12.0 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 0.2 ms | 1.2 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 274 | 5.4 ms | 5.5 ms | 5.8 ms | 2.5 ms | 11.5 ms | 0 | 226 | 1.5 ms |
| 2 | adapter | 329 | 0.4 ms | 0.7 ms | 1.0 ms | 0.1 ms | 1.5 ms | 0 | 171 | 1.5 ms |
| 5 | basyx | 217 | 4.5 ms | 5.4 ms | 5.5 ms | 0.5 ms | 5.5 ms | 0 | 283 | 1.5 ms |
| 5 | adapter | 254 | 0.4 ms | 1.1 ms | 1.4 ms | -0.1 ms | 2.0 ms | 1 | 246 | 1.5 ms |
| 10 | basyx | 214 | 3.5 ms | 4.9 ms | 5.3 ms | -0.1 ms | 5.6 ms | 1 | 286 | 1.5 ms |
| 10 | adapter | 214 | 0.5 ms | 1.3 ms | 2.0 ms | 0.0 ms | 2.6 ms | 0 | 286 | 1.5 ms |
| 20 | basyx | 181 | 2.5 ms | 5.7 ms | 8.6 ms | -1.4 ms | 9.4 ms | 4 | 319 | 1.6 ms |
| 20 | adapter | 38 | 2.1 ms | 12.9 ms | 14.4 ms | 0.3 ms | 14.4 ms | 0 | 462 | 1.6 ms |
| 50 | basyx | 188 | 2.6 ms | 5.5 ms | 9.1 ms | -1.2 ms | 9.7 ms | 13 | 312 | 1.8 ms |
| 50 | adapter | 29 | 33.8 ms | 60.4 ms | 67.4 ms | 1.6 ms | 67.4 ms | 0 | 471 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 49.6% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 33.9% |
| **pipeline** | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 13.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 49.3% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 34.7% |
| **pipeline** | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 18.7% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 37.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.6% |
| **pipeline** | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 100% |

Pipeline p50 0.4 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.5% |
| handoff | 500 | 0.1 ms | 0.4 ms | 0.5 ms | 22.8% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 34.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.6% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.3% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 26.0% |
| publish | 500 | 0.2 ms | 0.2 ms | 0.4 ms | 32.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 27.3% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.0% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.0% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 35.5% |
| publish | 500 | 0.2 ms | 0.2 ms | 0.4 ms | 28.6% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 23.0% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 27% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 18.0% |
| reconstruct | 418 | 0.1 ms | 0.1 ms | 0.1 ms | 9.0% |
| handoff | 418 | 0.2 ms | 0.5 ms | 0.6 ms | 30.6% |
| publish | 418 | 0.1 ms | 0.3 ms | 0.5 ms | 23.7% |
| store | 418 | 0.1 ms | 0.2 ms | 0.4 ms | 18.8% |
| **pipeline** | 500 | 0.5 ms | 1.0 ms | 1.2 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 33.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 33.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:41:29Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34980 | 235 | 235 | 0/265 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/48828 | 187 | 187 | 0/313 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/20706 | 296 | 296 | 0/204 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/29890 | 255 | 255 | 0/245 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24310 | 279 | 279 | 0/221 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/27966 | 263 | 263 | 0/237 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0057% | 1/17578 | 312 | 312 | 0/188 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/990 | 455 | 455 | 0/45 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0049% | 1/20301 | 298 | 298 | 0/202 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 412 | 0.0000% | 0/190 | 480 | 392 | 0/20 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.7 ms | 4.5 ms | 12.8 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.5 ms | 0.6 ms | 0.9 ms | 0.1 ms | 12.6 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.4 ms | 5.8 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 0.2 ms | 1.1 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 265 | 5.3 ms | 5.5 ms | 5.5 ms | 3.4 ms | 9.6 ms | 0 | 235 | 1.5 ms |
| 2 | adapter | 313 | 0.4 ms | 0.6 ms | 0.9 ms | 0.1 ms | 1.4 ms | 0 | 187 | 1.5 ms |
| 5 | basyx | 204 | 4.5 ms | 5.3 ms | 5.4 ms | 0.5 ms | 6.0 ms | 0 | 296 | 1.6 ms |
| 5 | adapter | 245 | 0.4 ms | 0.9 ms | 1.1 ms | 0.1 ms | 1.3 ms | 0 | 255 | 1.6 ms |
| 10 | basyx | 221 | 3.3 ms | 5.6 ms | 7.7 ms | -0.6 ms | 9.3 ms | 3 | 279 | 1.5 ms |
| 10 | adapter | 237 | 0.4 ms | 1.0 ms | 1.6 ms | -0.0 ms | 1.6 ms | 1 | 263 | 1.5 ms |
| 20 | basyx | 188 | 2.6 ms | 5.9 ms | 12.3 ms | -0.7 ms | 14.7 ms | 5 | 312 | 1.7 ms |
| 20 | adapter | 45 | 1.7 ms | 7.4 ms | 9.9 ms | 0.3 ms | 9.9 ms | 0 | 455 | 1.7 ms |
| 50 | basyx | 202 | 2.3 ms | 5.3 ms | 5.6 ms | -32.1 ms | 5.7 ms | 11 | 298 | 1.8 ms |
| 50 | adapter | 20 | 21.4 ms | 61.6 ms | 80.8 ms | 1.2 ms | 80.8 ms | 0 | 480 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 49.1% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 33.9% |
| **pipeline** | 1000 | 0.5 ms | 0.6 ms | 0.7 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 13.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 49.3% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 33.9% |
| **pipeline** | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.4% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 12.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 20.3% |
| publish | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 37.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 27.5% |
| **pipeline** | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 100% |

Pipeline p50 0.4 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 12.5% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 23.3% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 33.6% |
| store | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 28.6% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 12.6% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 24.0% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 33.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 28.2% |
| **pipeline** | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 100% |

Pipeline p50 0.4 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 10.0% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 36.5% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 27.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 23.8% |
| **pipeline** | 500 | 0.6 ms | 0.9 ms | 1.4 ms | 100% |

Pipeline p50 0.6 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 35% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 19.0% |
| reconstruct | 412 | 0.1 ms | 0.1 ms | 0.2 ms | 8.1% |
| handoff | 412 | 0.2 ms | 0.5 ms | 0.9 ms | 31.2% |
| publish | 412 | 0.1 ms | 0.4 ms | 0.6 ms | 22.1% |
| store | 412 | 0.1 ms | 0.3 ms | 0.4 ms | 19.5% |
| **pipeline** | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 21.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 20.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

## mongo-kafka-c2a-delete (kafka)

Probe element `OrderingProbe` on `urn:aas-stream-adapter:ordering:disposable`, 2026-12-17T14:43:47Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37675 | 225 | 225 | 0/275 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/55278 | 167 | 167 | 0/333 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/25878 | 272 | 272 | 0/228 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23871 | 281 | 281 | 0/219 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/26565 | 269 | 269 | 0/231 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0053% | 1/18721 | 306 | 306 | 0/194 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/2926 | 423 | 423 | 0/77 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0308% | 6/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 498 | 0.0000% | 0/210 | 479 | 477 | 0/21 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 5.7 ms | 4.4 ms | 7.7 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 0.2 ms | 1.1 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.4 ms | 20.5 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 0.4 ms | 0.5 ms | 0.9 ms | 0.2 ms | 13.4 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 275 | 5.4 ms | 5.5 ms | 5.5 ms | 3.5 ms | 6.7 ms | 0 | 225 | 1.5 ms |
| 2 | adapter | 333 | 0.4 ms | 0.7 ms | 1.1 ms | 0.1 ms | 1.2 ms | 0 | 167 | 1.5 ms |
| 5 | basyx | 198 | 4.6 ms | 5.3 ms | 5.5 ms | 1.5 ms | 5.5 ms | 0 | 302 | 1.6 ms |
| 5 | adapter | 228 | 0.4 ms | 0.9 ms | 1.4 ms | -0.0 ms | 1.6 ms | 2 | 272 | 1.6 ms |
| 10 | basyx | 219 | 2.9 ms | 5.2 ms | 5.5 ms | -0.6 ms | 5.6 ms | 2 | 281 | 1.5 ms |
| 10 | adapter | 231 | 0.4 ms | 1.1 ms | 1.6 ms | 0.0 ms | 2.4 ms | 0 | 269 | 1.5 ms |
| 20 | basyx | 194 | 2.7 ms | 9.1 ms | 12.9 ms | -0.5 ms | 12.9 ms | 4 | 306 | 1.6 ms |
| 20 | adapter | 77 | 0.9 ms | 2.6 ms | 9.3 ms | 0.2 ms | 9.3 ms | 0 | 423 | 1.6 ms |
| 50 | basyx | 198 | 2.2 ms | 5.3 ms | 6.7 ms | -0.6 ms | 7.4 ms | 10 | 302 | 1.8 ms |
| 50 | adapter | 21 | 10.7 ms | 39.8 ms | 54.6 ms | 0.7 ms | 54.6 ms | 0 | 479 | 1.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 2.7% |
| reconstruct | 1000 | 0.1 ms | 0.1 ms | 0.1 ms | 13.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 49.4% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 34.1% |
| **pipeline** | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.6% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 13.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 49.0% |
| store | 500 | 0.2 ms | 0.2 ms | 0.2 ms | 35.1% |
| **pipeline** | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.3% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.0% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.6 ms | 19.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 38.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 28.6% |
| **pipeline** | 500 | 0.5 ms | 0.9 ms | 0.9 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.2% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.7% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 24.6% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 33.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.2 ms | 27.1% |
| **pipeline** | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 12.2% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 25.0% |
| publish | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 32.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 28.2% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.8% |
| reconstruct | 500 | 0.1 ms | 0.1 ms | 0.1 ms | 11.0% |
| handoff | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 34.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 28.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 24.4% |
| **pipeline** | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 0.9 ms — the decomposition accounts for about 58% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 2.1% |
| reconstruct | 498 | 0.1 ms | 0.1 ms | 0.1 ms | 9.8% |
| handoff | 498 | 0.2 ms | 0.5 ms | 0.8 ms | 37.6% |
| publish | 498 | 0.1 ms | 0.3 ms | 0.6 ms | 27.7% |
| store | 498 | 0.1 ms | 0.3 ms | 0.4 ms | 22.7% |
| **pipeline** | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 100% |

Pipeline p50 0.5 ms of end-to-end p50 10.7 ms — the decomposition accounts for about 5% of the measured latency; the remaining 10.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 5; duplicate commit keys 0.

