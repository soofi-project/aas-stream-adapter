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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:29:46Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0192% | 2/10440 | 355 | 355 | 0/145 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.9 ms | 10.5 ms | 13.5 ms | 0.0 ms | 17.2 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.9 ms | 3.8 ms | 8.1 ms | 0.0 ms | 11.1 ms | 0 | 0 | 3.9 ms |
| 1 | bridge | 1000 | 1.9 ms | 3.9 ms | 8.1 ms | 0.0 ms | 11.1 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.4 ms | 8.1 ms | 11.5 ms | 1.9 ms | 12.8 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.7 ms | 3.7 ms | 7.1 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 1 | bridge | 500 | 1.6 ms | 3.5 ms | 6.8 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 145 | -1.9 ms | 9.2 ms | 13.5 ms | -17.4 ms | 21.2 ms | 83 | 355 | 9.1 ms |
| 10 | adapter | 500 | 20.4 ms | 39.1 ms | 42.8 ms | 1.0 ms | 47.3 ms | 0 | 0 | 9.1 ms |
| 10 | bridge | 500 | 9.0 ms | 27.8 ms | 30.0 ms | 1.0 ms | 31.2 ms | 0 | 0 | 9.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 1000 | 0.8 ms | 1.9 ms | 2.3 ms | 44.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.7 ms | 1.1 ms | 1.3 ms | 34.0% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 20.0% |
| **pipeline** | 1000 | 2.1 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 50.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 29.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.1% |
| **pipeline** | 500 | 1.8 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 3.2 ms | 46.8% |
| handoff | 500 | 0.0 ms | 0.9 ms | 8.1 ms | 7.6% |
| publish | 500 | 0.6 ms | 1.2 ms | 2.3 ms | 23.6% |
| store | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 20.6% |
| **pipeline** | 500 | 2.5 ms | 4.4 ms | 19.6 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 20.4 ms — the decomposition accounts for about 12% of the measured latency; the remaining 17.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:31:11Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0358% | 4/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.3 ms | 8.3 ms | 11.5 ms | 1.7 ms | 13.1 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.5 ms | 7.0 ms | 0.0 ms | 8.9 ms | 0 | 0 | 3.7 ms |
| 1 | bridge | 1000 | 1.6 ms | 3.5 ms | 6.5 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 6.2 ms | 8.1 ms | 11.9 ms | 1.5 ms | 13.9 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.7 ms | 3.9 ms | 7.7 ms | 0.5 ms | 9.3 ms | 0 | 0 | 3.9 ms |
| 1 | bridge | 500 | 1.8 ms | 4.0 ms | 7.7 ms | 0.5 ms | 9.5 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 150 | -3.5 ms | 3.8 ms | 4.4 ms | -17.4 ms | 4.5 ms | 104 | 350 | 9.6 ms |
| 10 | adapter | 500 | 6.8 ms | 12.8 ms | 14.9 ms | 0.0 ms | 16.0 ms | 0 | 0 | 9.6 ms |
| 10 | bridge | 500 | 8.3 ms | 18.2 ms | 21.2 ms | 0.6 ms | 23.0 ms | 0 | 0 | 9.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.2 ms | 51.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.9 ms | 28.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.5 ms | 18.0% |
| **pipeline** | 1000 | 1.7 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 50.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.8 ms | 0.9 ms | 28.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.7% |
| **pipeline** | 500 | 1.9 ms | 2.8 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 2.9 ms | 50.4% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.9 ms | 4.7% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 23.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 20.3% |
| **pipeline** | 500 | 2.3 ms | 3.7 ms | 4.2 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 6.8 ms — the decomposition accounts for about 33% of the measured latency; the remaining 4.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:32:33Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0111% | 1/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.1 ms | 7.6 ms | 11.3 ms | 0.0 ms | 14.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.4 ms | 6.9 ms | -3.9 ms | 9.5 ms | 1 | 0 | 3.8 ms |
| 1 | bridge | 1000 | 1.6 ms | 3.8 ms | 6.9 ms | -3.9 ms | 9.5 ms | 1 | 0 | 3.8 ms |
| 1 | basyx | 500 | 4.9 ms | 7.7 ms | 10.5 ms | 0.0 ms | 11.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.6 ms | 3.4 ms | 7.2 ms | 0.0 ms | 8.6 ms | 0 | 0 | 3.7 ms |
| 1 | bridge | 500 | 1.6 ms | 3.6 ms | 7.0 ms | 0.0 ms | 9.1 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 135 | -3.3 ms | 3.5 ms | 6.1 ms | -22.5 ms | 7.9 ms | 88 | 365 | 9.4 ms |
| 10 | adapter | 500 | 7.2 ms | 12.3 ms | 14.9 ms | -16.3 ms | 16.4 ms | 15 | 0 | 9.4 ms |
| 10 | bridge | 500 | 8.4 ms | 12.4 ms | 14.4 ms | -15.8 ms | 16.7 ms | 15 | 0 | 9.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 50.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.8 ms | 0.9 ms | 28.5% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 18.6% |
| **pipeline** | 1000 | 1.8 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 51.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 28.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.2% |
| **pipeline** | 500 | 1.7 ms | 2.6 ms | 2.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 2.9 ms | 51.1% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 4.8% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 23.0% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 19.6% |
| **pipeline** | 500 | 2.2 ms | 3.8 ms | 4.5 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 7.2 ms — the decomposition accounts for about 31% of the measured latency; the remaining 5.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:33:54Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 6.8 ms | 10.9 ms | 0.0 ms | 14.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.6 ms | 2.9 ms | 6.5 ms | 0.0 ms | 10.9 ms | 0 | 0 | 3.8 ms |
| 1 | bridge | 1000 | 1.6 ms | 3.1 ms | 6.8 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 6.9 ms | 10.6 ms | 1.5 ms | 12.0 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.5 ms | 2.8 ms | 5.9 ms | 0.0 ms | 6.9 ms | 0 | 0 | 3.9 ms |
| 1 | bridge | 500 | 1.6 ms | 3.0 ms | 6.4 ms | 0.0 ms | 7.9 ms | 0 | 0 | 3.9 ms |
| 10 | basyx | 139 | -2.6 ms | 3.2 ms | 4.0 ms | -12.2 ms | 4.4 ms | 93 | 361 | 8.9 ms |
| 10 | adapter | 500 | 6.5 ms | 12.9 ms | 14.7 ms | 1.0 ms | 15.6 ms | 0 | 0 | 8.9 ms |
| 10 | bridge | 500 | 6.2 ms | 12.8 ms | 14.8 ms | 0.5 ms | 15.6 ms | 0 | 0 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 51.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 27.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 18.5% |
| **pipeline** | 1000 | 1.7 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 27.2% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.4% |
| **pipeline** | 500 | 1.7 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 1.0 ms | 2.2 ms | 2.6 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 3.6% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 22.3% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 19.7% |
| **pipeline** | 500 | 2.0 ms | 3.5 ms | 3.9 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 6.5 ms — the decomposition accounts for about 31% of the measured latency; the remaining 4.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T01:35:15Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9730 | 360 | 360 | 0/140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.9 ms | 7.1 ms | 10.7 ms | 1.8 ms | 13.4 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.0 ms | 6.7 ms | 0.0 ms | 9.3 ms | 0 | 0 | 3.8 ms |
| 1 | bridge | 1000 | 1.6 ms | 3.3 ms | 7.0 ms | 0.0 ms | 10.3 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 5.9 ms | 7.3 ms | 10.1 ms | 1.5 ms | 11.8 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.5 ms | 3.1 ms | 6.0 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.8 ms |
| 1 | bridge | 500 | 1.6 ms | 3.2 ms | 6.4 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.8 ms |
| 10 | basyx | 140 | -3.4 ms | 2.7 ms | 6.7 ms | -15.9 ms | 8.4 ms | 98 | 360 | 9.5 ms |
| 10 | adapter | 500 | 11.6 ms | 20.7 ms | 23.4 ms | 1.5 ms | 24.7 ms | 0 | 0 | 9.5 ms |
| 10 | bridge | 500 | 8.5 ms | 20.5 ms | 22.8 ms | 1.5 ms | 26.1 ms | 0 | 0 | 9.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 52.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 27.2% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.1% |
| **pipeline** | 1000 | 1.7 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 52.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.8 ms | 27.7% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.2% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 2.8 ms | 51.8% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.0 ms | 4.9% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.7 ms | 22.5% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 19.4% |
| **pipeline** | 500 | 2.2 ms | 3.7 ms | 4.6 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 11.6 ms — the decomposition accounts for about 19% of the measured latency; the remaining 9.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

