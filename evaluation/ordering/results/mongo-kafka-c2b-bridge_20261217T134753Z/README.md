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

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:47:53Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0047% | 1/21321 | 293 | 293 | 0/207 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.4 ms | 7.9 ms | 8.9 ms | 4.8 ms | 17.1 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 1000 | 1.6 ms | 2.8 ms | 3.4 ms | 1.1 ms | 14.6 ms | 0 | 0 | 1.6 ms |
| 1 | bridge | 1000 | 1.9 ms | 2.8 ms | 3.9 ms | 1.3 ms | 28.0 ms | 0 | 0 | 1.6 ms |
| 1 | basyx | 500 | 5.9 ms | 6.2 ms | 6.7 ms | 4.6 ms | 12.5 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 1.4 ms | 2.6 ms | 2.9 ms | 1.1 ms | 3.2 ms | 0 | 0 | 1.6 ms |
| 1 | bridge | 500 | 1.7 ms | 2.0 ms | 2.3 ms | 1.2 ms | 6.5 ms | 0 | 0 | 1.6 ms |
| 10 | basyx | 207 | 2.4 ms | 5.7 ms | 16.8 ms | -2.4 ms | 17.5 ms | 14 | 293 | 3.0 ms |
| 10 | adapter | 500 | 64.5 ms | 103.9 ms | 106.0 ms | 1.3 ms | 106.7 ms | 0 | 0 | 3.0 ms |
| 10 | bridge | 500 | 68.5 ms | 147.9 ms | 153.5 ms | 1.8 ms | 154.7 ms | 0 | 0 | 3.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 1000 | 1.0 ms | 2.0 ms | 2.2 ms | 59.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.8 ms | 1.1 ms | 22.7% |
| store | 1000 | 0.3 ms | 0.6 ms | 0.9 ms | 16.5% |
| **pipeline** | 1000 | 1.7 ms | 2.8 ms | 3.4 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.2 ms | 67.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 13.2% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.5 ms | 67.9% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.8 ms | 1.5% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.4 ms | 16.6% |
| store | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 13.0% |
| **pipeline** | 500 | 1.4 ms | 3.2 ms | 5.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 64.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 63.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:49:10Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23436 | 283 | 283 | 0/217 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 6.1 ms | 6.7 ms | 4.6 ms | 14.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.7 ms | 3.1 ms | 0.6 ms | 10.8 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 1000 | 1.8 ms | 694.9 ms | 975.9 ms | 1.0 ms | 1040.8 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.8 ms | 6.1 ms | 4.4 ms | 13.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.4 ms | 2.6 ms | 2.9 ms | 0.8 ms | 12.8 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 500 | 1.8 ms | 3.5 ms | 3.7 ms | 1.0 ms | 12.9 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 217 | 1.4 ms | 5.1 ms | 7.9 ms | -2.4 ms | 9.3 ms | 44 | 283 | 3.0 ms |
| 10 | adapter | 500 | 120.3 ms | 192.4 ms | 196.6 ms | 3.2 ms | 197.9 ms | 0 | 0 | 3.0 ms |
| 10 | bridge | 500 | 232.3 ms | 320.0 ms | 328.4 ms | 5.0 ms | 329.8 ms | 0 | 0 | 3.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 1000 | 1.0 ms | 2.0 ms | 2.2 ms | 69.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.6 ms | 17.0% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 11.9% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.2 ms | 70.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 16.7% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 71.0% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.0% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 14.6% |
| store | 500 | 0.1 ms | 0.4 ms | 0.9 ms | 12.4% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 120.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 119.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:50:26Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0088% | 2/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 6.2 ms | 4.6 ms | 14.9 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.4 ms | 2.8 ms | 0.9 ms | 7.2 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 1000 | 1.8 ms | 3.5 ms | 3.7 ms | 1.2 ms | 7.1 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.8 ms | 6.5 ms | 4.8 ms | 7.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 0.8 ms | 3.0 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 500 | 1.8 ms | 3.5 ms | 3.7 ms | 1.3 ms | 4.4 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 214 | 1.7 ms | 3.7 ms | 5.1 ms | -1.1 ms | 5.9 ms | 24 | 286 | 3.1 ms |
| 10 | adapter | 500 | 107.8 ms | 181.3 ms | 188.4 ms | 2.0 ms | 189.0 ms | 0 | 0 | 3.1 ms |
| 10 | bridge | 500 | 201.1 ms | 307.3 ms | 316.7 ms | 4.0 ms | 317.4 ms | 0 | 0 | 3.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.1 ms | 71.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 16.0% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.4% |
| **pipeline** | 1000 | 1.3 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.0 ms | 70.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 16.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.3 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 71.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 14.9% |
| store | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 107.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 106.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:51:41Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/20706 | 296 | 296 | 0/204 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 6.0 ms | 4.3 ms | 14.1 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.5 ms | 2.9 ms | 0.9 ms | 3.5 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 1000 | 1.8 ms | 3.4 ms | 3.7 ms | 1.2 ms | 14.0 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.4 ms | 5.6 ms | 5.7 ms | 4.4 ms | 6.4 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.4 ms | 2.5 ms | 3.0 ms | 0.9 ms | 3.8 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 500 | 1.8 ms | 3.4 ms | 3.8 ms | 1.2 ms | 4.1 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 204 | 1.6 ms | 4.1 ms | 5.6 ms | -4.5 ms | 8.0 ms | 35 | 296 | 3.3 ms |
| 10 | adapter | 500 | 117.0 ms | 174.4 ms | 176.5 ms | 1.6 ms | 177.1 ms | 0 | 0 | 3.3 ms |
| 10 | bridge | 500 | 226.1 ms | 305.8 ms | 315.5 ms | 3.4 ms | 317.9 ms | 0 | 0 | 3.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 1000 | 1.0 ms | 1.9 ms | 2.2 ms | 71.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 15.7% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 11.2% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.3 ms | 72.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 15.2% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.0% |
| **pipeline** | 500 | 1.4 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 74.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 13.3% |
| store | 500 | 0.1 ms | 0.4 ms | 0.5 ms | 11.0% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 117.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 115.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:52:56Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 1 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.4 ms | 5.6 ms | 5.9 ms | 4.9 ms | 16.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.3 ms | 2.8 ms | 0.9 ms | 16.0 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 1000 | 1.8 ms | 3.4 ms | 3.7 ms | 1.1 ms | 15.9 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.4 ms | 5.5 ms | 5.6 ms | 4.8 ms | 13.9 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.8 ms | 0.9 ms | 3.2 ms | 0 | 0 | 1.5 ms |
| 1 | bridge | 500 | 1.8 ms | 3.4 ms | 3.6 ms | 1.0 ms | 3.9 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 198 | 1.5 ms | 3.9 ms | 5.6 ms | -0.9 ms | 5.6 ms | 17 | 302 | 3.3 ms |
| 10 | adapter | 500 | 103.9 ms | 179.1 ms | 182.5 ms | 3.5 ms | 185.1 ms | 0 | 0 | 3.3 ms |
| 10 | bridge | 500 | 230.3 ms | 317.7 ms | 328.3 ms | 4.4 ms | 330.5 ms | 0 | 0 | 3.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 71.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 15.6% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.0% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 71.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 15.9% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 72.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 14.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 11.3% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 103.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 102.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

