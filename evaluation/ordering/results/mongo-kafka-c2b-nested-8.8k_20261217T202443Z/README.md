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

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:24:43Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0092% | 2/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.4 ms | 7.8 ms | 8.9 ms | 4.8 ms | 16.6 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 1000 | 1.6 ms | 2.8 ms | 3.3 ms | 0.8 ms | 16.3 ms | 0 | 0 | 1.6 ms |
| 1 | basyx | 500 | 6.0 ms | 6.2 ms | 6.4 ms | 4.7 ms | 7.0 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 1.5 ms | 2.6 ms | 2.9 ms | 1.0 ms | 7.0 ms | 0 | 0 | 1.6 ms |
| 10 | basyx | 209 | 2.5 ms | 6.4 ms | 22.8 ms | -1.4 ms | 47.4 ms | 7 | 291 | 2.7 ms |
| 10 | adapter | 500 | 8.2 ms | 15.5 ms | 18.8 ms | 0.9 ms | 22.9 ms | 0 | 0 | 2.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 55.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.9 ms | 1.3 ms | 25.7% |
| store | 1000 | 0.3 ms | 0.7 ms | 0.9 ms | 17.5% |
| **pipeline** | 1000 | 1.7 ms | 2.8 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 61.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 22.5% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 14.8% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 63.8% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.6 ms | 1.4% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 18.7% |
| store | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 15.1% |
| **pipeline** | 500 | 1.4 ms | 2.8 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 8.2 ms — the decomposition accounts for about 17% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:26:02Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/26106 | 271 | 271 | 0/229 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.8 ms | 6.1 ms | 6.4 ms | 4.6 ms | 12.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.5 ms | 3.3 ms | 0.9 ms | 12.6 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.7 ms | 5.9 ms | 6.0 ms | 4.5 ms | 11.3 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 3.0 ms | 0.7 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 229 | 1.5 ms | 4.9 ms | 5.8 ms | -2.2 ms | 6.0 ms | 40 | 271 | 2.7 ms |
| 10 | adapter | 500 | 65.8 ms | 135.5 ms | 137.7 ms | 2.3 ms | 138.4 ms | 0 | 0 | 2.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.3 ms | 64.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 20.6% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 13.4% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 69.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 17.0% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.5% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 71.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 15.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.5% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 65.8 ms — the decomposition accounts for about 2% of the measured latency; the remaining 64.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:27:17Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/25878 | 272 | 272 | 0/228 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 5.9 ms | 6.4 ms | 4.4 ms | 11.1 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 2.9 ms | 0.8 ms | 10.9 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.8 ms | 5.9 ms | 4.6 ms | 10.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.2 ms | 2.3 ms | 2.6 ms | 0.9 ms | 10.7 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 228 | 1.6 ms | 5.6 ms | 5.9 ms | -2.4 ms | 9.6 ms | 37 | 272 | 2.7 ms |
| 10 | adapter | 500 | 99.9 ms | 143.9 ms | 146.2 ms | 2.1 ms | 147.7 ms | 0 | 0 | 2.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 69.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.5% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.8% |
| **pipeline** | 1000 | 1.3 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 1.9 ms | 69.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 17.0% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.5% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 73.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 13.9% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.0% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 99.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 98.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:28:32Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24976 | 276 | 276 | 0/224 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.8 ms | 6.0 ms | 4.5 ms | 11.9 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 3.1 ms | 0.7 ms | 11.7 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.9 ms | 4.5 ms | 15.0 ms | 0 | 0 | 1.3 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 0.9 ms | 3.6 ms | 0 | 0 | 1.3 ms |
| 10 | basyx | 224 | 1.6 ms | 5.0 ms | 16.0 ms | -3.5 ms | 17.1 ms | 37 | 276 | 2.8 ms |
| 10 | adapter | 500 | 72.2 ms | 157.4 ms | 158.4 ms | 1.6 ms | 159.2 ms | 0 | 0 | 2.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.3 ms | 69.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.4% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.9% |
| **pipeline** | 1000 | 1.3 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 71.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 16.1% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 71.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 15.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 72.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 71.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T20:29:47Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18915 | 305 | 305 | 0/195 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.7 ms | 5.9 ms | 4.5 ms | 20.4 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.4 ms | 2.8 ms | 1.0 ms | 3.7 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.9 ms | 4.6 ms | 10.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 2.9 ms | 0.9 ms | 3.2 ms | 0 | 0 | 1.5 ms |
| 10 | basyx | 195 | 1.8 ms | 4.4 ms | 6.3 ms | -2.7 ms | 11.7 ms | 19 | 305 | 2.9 ms |
| 10 | adapter | 500 | 82.2 ms | 147.6 ms | 149.6 ms | 4.3 ms | 151.5 ms | 0 | 0 | 2.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 68.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.4 ms | 17.4% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 12.6% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 66.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.6% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 13.1% |
| **pipeline** | 500 | 1.4 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.2 ms | 72.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 11.6% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 82.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 81.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

