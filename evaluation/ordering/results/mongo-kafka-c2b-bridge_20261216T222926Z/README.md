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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:29:26Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0103% | 1/9730 | 360 | 360 | 0/140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.0 ms | 12.4 ms | 14.6 ms | 1.9 ms | 19.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.0 ms | 7.7 ms | 10.1 ms | 0.0 ms | 12.6 ms | 0 | 0 | 3.8 ms |
| 1 | bridge | 1000 | 2.0 ms | 7.6 ms | 9.8 ms | 0.0 ms | 12.6 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.4 ms | 8.9 ms | 12.0 ms | 1.7 ms | 13.1 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.7 ms | 5.1 ms | 7.6 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.8 ms |
| 1 | bridge | 500 | 1.7 ms | 5.1 ms | 7.1 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 140 | -1.0 ms | 14.5 ms | 22.4 ms | -10.6 ms | 22.5 ms | 76 | 360 | 9.8 ms |
| 10 | adapter | 500 | 18.4 ms | 44.7 ms | 52.3 ms | 0.0 ms | 56.7 ms | 0 | 0 | 9.8 ms |
| 10 | bridge | 500 | 9.2 ms | 29.6 ms | 37.4 ms | 0.0 ms | 39.1 ms | 0 | 0 | 9.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.6% |
| reconstruct | 1000 | 0.9 ms | 2.0 ms | 2.3 ms | 46.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.1 ms | 1.4 ms | 32.8% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.2 ms | 19.3% |
| **pipeline** | 1000 | 2.2 ms | 3.2 ms | 3.7 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 27.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.5% |
| **pipeline** | 500 | 1.9 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 1.3 ms | 2.7 ms | 3.4 ms | 50.9% |
| handoff | 500 | 0.0 ms | 0.8 ms | 4.6 ms | 5.3% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.1 ms | 22.5% |
| store | 500 | 0.5 ms | 0.9 ms | 2.8 ms | 20.1% |
| **pipeline** | 500 | 2.7 ms | 4.8 ms | 19.7 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 18.4 ms — the decomposition accounts for about 14% of the measured latency; the remaining 15.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:30:52Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.3 ms | 9.2 ms | 12.5 ms | 0.0 ms | 13.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.6 ms | 5.1 ms | 8.3 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.7 ms |
| 1 | bridge | 1000 | 1.6 ms | 5.0 ms | 8.0 ms | 0.0 ms | 9.9 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.1 ms | 10.3 ms | 12.7 ms | 0.0 ms | 14.2 ms | 0 | 0 | 3.5 ms |
| 1 | adapter | 500 | 1.7 ms | 7.0 ms | 8.4 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.5 ms |
| 1 | bridge | 500 | 2.0 ms | 7.3 ms | 8.6 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.5 ms |
| 10 | basyx | 150 | -2.9 ms | 2.8 ms | 4.8 ms | -13.7 ms | 6.0 ms | 91 | 350 | 9.5 ms |
| 10 | adapter | 500 | 8.6 ms | 15.7 ms | 18.6 ms | 1.5 ms | 21.2 ms | 0 | 0 | 9.5 ms |
| 10 | bridge | 500 | 8.1 ms | 17.1 ms | 22.3 ms | 1.5 ms | 23.4 ms | 0 | 0 | 9.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.1 ms | 54.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 26.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 17.1% |
| **pipeline** | 1000 | 1.8 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 53.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 27.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.9 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.5 ms | 2.8 ms | 54.7% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 3.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 21.9% |
| store | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 19.0% |
| **pipeline** | 500 | 2.2 ms | 3.7 ms | 4.4 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 8.6 ms — the decomposition accounts for about 25% of the measured latency; the remaining 6.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:32:14Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0081% | 1/12403 | 342 | 342 | 0/158 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.7 ms | 11.3 ms | 1.5 ms | 14.6 ms | 0 | 0 | 3.5 ms |
| 1 | adapter | 1000 | 1.6 ms | 6.0 ms | 7.6 ms | 0.0 ms | 9.1 ms | 0 | 0 | 3.5 ms |
| 1 | bridge | 1000 | 1.8 ms | 6.5 ms | 8.2 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.5 ms |
| 1 | basyx | 500 | 6.0 ms | 8.9 ms | 11.1 ms | 1.5 ms | 12.4 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.6 ms | 4.9 ms | 7.4 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.6 ms |
| 1 | bridge | 500 | 1.7 ms | 5.2 ms | 7.6 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 158 | -3.6 ms | 2.7 ms | 5.2 ms | -13.1 ms | 6.5 ms | 107 | 342 | 9.6 ms |
| 10 | adapter | 500 | 27.3 ms | 42.5 ms | 44.0 ms | 2.1 ms | 45.4 ms | 0 | 0 | 9.6 ms |
| 10 | bridge | 500 | 33.9 ms | 41.8 ms | 43.0 ms | 2.0 ms | 46.5 ms | 0 | 0 | 9.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.2 ms | 54.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.6 ms | 0.8 ms | 26.3% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 17.4% |
| **pipeline** | 1000 | 1.8 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.7 ms | 26.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.8 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.3 ms | 2.7 ms | 3.4 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.2 ms | 4.1% |
| publish | 500 | 0.5 ms | 1.2 ms | 1.6 ms | 22.0% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 18.5% |
| **pipeline** | 500 | 2.5 ms | 4.2 ms | 4.9 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 27.3 ms — the decomposition accounts for about 9% of the measured latency; the remaining 24.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:33:35Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.1 ms | 11.2 ms | 0.0 ms | 12.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 1.6 ms | 5.1 ms | 7.3 ms | 0.0 ms | 9.2 ms | 0 | 0 | 3.6 ms |
| 1 | bridge | 1000 | 1.7 ms | 5.3 ms | 7.9 ms | 0.0 ms | 10.1 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 5.9 ms | 9.5 ms | 11.3 ms | 0.0 ms | 13.4 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.6 ms | 5.6 ms | 7.5 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.6 ms |
| 1 | bridge | 500 | 1.6 ms | 5.8 ms | 7.4 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 144 | -2.8 ms | 3.3 ms | 3.7 ms | -12.1 ms | 5.3 ms | 88 | 356 | 9.0 ms |
| 10 | adapter | 500 | 7.1 ms | 11.1 ms | 13.3 ms | 0.0 ms | 16.1 ms | 0 | 0 | 9.0 ms |
| 10 | bridge | 500 | 6.7 ms | 12.0 ms | 13.8 ms | 0.0 ms | 15.2 ms | 0 | 0 | 9.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 2.0 ms | 2.2 ms | 54.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 25.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 17.4% |
| **pipeline** | 1000 | 1.8 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 54.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.6 ms | 0.8 ms | 26.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.3% |
| **pipeline** | 500 | 1.7 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 2.7 ms | 56.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 2.1% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 21.3% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 18.3% |
| **pipeline** | 500 | 2.1 ms | 3.4 ms | 3.8 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 7.1 ms — the decomposition accounts for about 29% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-16T22:34:56Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0184% | 2/10878 | 352 | 352 | 0/148 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 9.4 ms | 11.1 ms | 1.6 ms | 13.9 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 1.6 ms | 5.3 ms | 7.4 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.6 ms |
| 1 | bridge | 1000 | 1.7 ms | 5.3 ms | 7.4 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 5.9 ms | 9.5 ms | 11.5 ms | 0.0 ms | 13.7 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.6 ms | 5.6 ms | 7.9 ms | 0.0 ms | 9.2 ms | 0 | 0 | 3.7 ms |
| 1 | bridge | 500 | 1.6 ms | 5.6 ms | 7.8 ms | 0.0 ms | 10.2 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 148 | -3.4 ms | 3.7 ms | 5.7 ms | -11.2 ms | 5.9 ms | 97 | 352 | 9.3 ms |
| 10 | adapter | 500 | 7.9 ms | 12.1 ms | 13.6 ms | 1.0 ms | 14.8 ms | 0 | 0 | 9.3 ms |
| 10 | bridge | 500 | 6.0 ms | 9.5 ms | 10.3 ms | 0.0 ms | 12.0 ms | 0 | 0 | 9.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 2.0 ms | 2.2 ms | 54.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 26.1% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 17.3% |
| **pipeline** | 1000 | 1.7 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 55.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 25.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 17.0% |
| **pipeline** | 500 | 1.7 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 2.8 ms | 56.5% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.4% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 21.4% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 18.3% |
| **pipeline** | 500 | 2.0 ms | 3.5 ms | 4.2 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 7.9 ms — the decomposition accounts for about 26% of the measured latency; the remaining 5.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

