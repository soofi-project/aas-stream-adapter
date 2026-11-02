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

Where a cell shows fewer **events** than **commits** on an MQTT run, part of the gap is transport, not publisher: BaSyx' MQTT feature publishes at QoS 0, so the broker is free to drop under load, and a subscription cannot ask for more than was published. Each dropped message either raises `Lost` by one (it carried a value nothing else carried) or lowers `Stale` by one (it was the duplicate), and which of the two is not recoverable — so the publisher's own loss in such a cell is bounded below by `Stale` and above by `Lost` rather than being a single number. Cells with `Events` = `Commits` are unaffected, as are all Kafka cells.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-06T09:01:23Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.0 ms | 5.7 ms | 8.1 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 2.0 ms | 5.5 ms | 7.6 ms | 0.0 ms | 11.1 ms | 0 | 0 | 3.7 ms |
| 1 | bridge | 1000 | 1.9 ms | 5.3 ms | 7.4 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.9 ms | 3.7 ms | 5.7 ms | 0.0 ms | 7.6 ms | 0 | 0 | 4.6 ms |
| 1 | adapter | 500 | 2.0 ms | 4.1 ms | 5.7 ms | 0.0 ms | 7.6 ms | 0 | 0 | 4.6 ms |
| 1 | bridge | 500 | 1.9 ms | 3.8 ms | 6.2 ms | 0.0 ms | 7.6 ms | 0 | 0 | 4.6 ms |
| 10 | basyx | 112 | -7.9 ms | 44.3 ms | 47.6 ms | -20.2 ms | 53.4 ms | 89 | 388 | 12.4 ms |
| 10 | adapter | 500 | 205.2 ms | 371.2 ms | 376.2 ms | 2.4 ms | 384.1 ms | 0 | 0 | 12.4 ms |
| 10 | bridge | 500 | 199.0 ms | 389.5 ms | 393.6 ms | 2.4 ms | 439.0 ms | 0 | 0 | 12.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 1000 | 1.0 ms | 1.7 ms | 2.0 ms | 48.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.6 ms | 28.4% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 21.3% |
| **pipeline** | 1000 | 2.3 ms | 3.2 ms | 4.2 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.0% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 2.5 ms | 52.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.3 ms | 26.6% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 19.0% |
| **pipeline** | 500 | 2.2 ms | 3.5 ms | 4.5 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.3 ms | 2.6 ms | 3.2 ms | 49.4% |
| handoff | 500 | 0.0 ms | 1.2 ms | 50.3 ms | 6.6% |
| publish | 500 | 0.6 ms | 1.2 ms | 47.4 ms | 22.4% |
| store | 500 | 0.5 ms | 1.1 ms | 19.6 ms | 20.4% |
| **pipeline** | 500 | 2.9 ms | 21.7 ms | 57.7 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 205.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 202.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-06T09:02:43Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.3 ms | 3.9 ms | 6.9 ms | -1.2 ms | 10.4 ms | 2 | 0 | 4.2 ms |
| 1 | adapter | 1000 | 1.7 ms | 4.2 ms | 7.3 ms | -1.2 ms | 10.4 ms | 2 | 0 | 4.2 ms |
| 1 | bridge | 1000 | 1.8 ms | 10.4 ms | 259.0 ms | 0.0 ms | 313.0 ms | 0 | 0 | 4.2 ms |
| 1 | basyx | 500 | 1.4 ms | 3.3 ms | 6.2 ms | -1.6 ms | 8.4 ms | 4 | 0 | 4.3 ms |
| 1 | adapter | 500 | 1.8 ms | 3.9 ms | 6.9 ms | -0.5 ms | 8.4 ms | 2 | 0 | 4.3 ms |
| 1 | bridge | 500 | 2.4 ms | 4.5 ms | 7.6 ms | 0.0 ms | 11.2 ms | 0 | 0 | 4.3 ms |
| 10 | basyx | 112 | -9.5 ms | -3.9 ms | -1.8 ms | -19.9 ms | 3.1 ms | 111 | 388 | 13.9 ms |
| 10 | adapter | 500 | 68.9 ms | 77.9 ms | 81.2 ms | 2.1 ms | 83.2 ms | 0 | 0 | 13.9 ms |
| 10 | bridge | 500 | 66.7 ms | 77.6 ms | 80.5 ms | 3.7 ms | 83.9 ms | 0 | 0 | 13.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 1.0 ms | 1.7 ms | 2.3 ms | 55.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.6 ms | 24.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 18.1% |
| **pipeline** | 1000 | 2.0 ms | 2.8 ms | 3.9 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.3 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.9 ms | 2.4 ms | 25.3% |
| store | 500 | 0.4 ms | 0.6 ms | 1.0 ms | 18.4% |
| **pipeline** | 500 | 2.1 ms | 3.2 ms | 4.3 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.3 ms | 2.7 ms | 4.4 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.8 ms | 3.0% |
| publish | 500 | 0.5 ms | 1.1 ms | 2.3 ms | 21.7% |
| store | 500 | 0.5 ms | 0.9 ms | 2.0 ms | 19.5% |
| **pipeline** | 500 | 2.5 ms | 4.7 ms | 6.8 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 68.9 ms — the decomposition accounts for about 4% of the measured latency; the remaining 66.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-06T09:04:00Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 1.9 ms | 5.1 ms | 0.0 ms | 7.3 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 1.6 ms | 2.7 ms | 6.0 ms | 0.0 ms | 19.0 ms | 0 | 0 | 4.4 ms |
| 1 | bridge | 1000 | 2.1 ms | 3.3 ms | 6.2 ms | 0.0 ms | 19.7 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.0 ms | 4.5 ms | 7.1 ms | 0.0 ms | 14.1 ms | 0 | 0 | 4.2 ms |
| 1 | adapter | 500 | 1.6 ms | 5.1 ms | 7.3 ms | 0.0 ms | 14.1 ms | 0 | 0 | 4.2 ms |
| 1 | bridge | 500 | 2.2 ms | 5.7 ms | 8.1 ms | 0.0 ms | 15.4 ms | 0 | 0 | 4.2 ms |
| 10 | basyx | 104 | -8.8 ms | -5.1 ms | -2.1 ms | -14.8 ms | 0.5 ms | 103 | 396 | 12.7 ms |
| 10 | adapter | 500 | 46.5 ms | 71.9 ms | 75.3 ms | 1.6 ms | 77.3 ms | 0 | 0 | 12.7 ms |
| 10 | bridge | 500 | 59.8 ms | 73.7 ms | 78.7 ms | 2.1 ms | 80.3 ms | 0 | 0 | 12.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 1.9 ms | 56.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.8 ms | 23.8% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 18.0% |
| **pipeline** | 1000 | 1.9 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 24.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 17.7% |
| **pipeline** | 500 | 1.9 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 2.7 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.3% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 21.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 19.3% |
| **pipeline** | 500 | 2.3 ms | 3.5 ms | 4.1 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 46.5 ms — the decomposition accounts for about 5% of the measured latency; the remaining 44.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-06T09:05:17Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5050 | 399 | 399 | 0/101 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.6 ms | 5.8 ms | -1.2 ms | 12.7 ms | 3 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.4 ms | 6.8 ms | 0.0 ms | 13.7 ms | 0 | 0 | 4.5 ms |
| 1 | bridge | 1000 | 2.1 ms | 3.8 ms | 7.1 ms | 0.0 ms | 14.2 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 0.7 ms | 2.5 ms | 6.9 ms | 0.0 ms | 12.9 ms | 0 | 0 | 4.5 ms |
| 1 | adapter | 500 | 1.6 ms | 4.0 ms | 7.0 ms | 0.0 ms | 14.0 ms | 0 | 0 | 4.5 ms |
| 1 | bridge | 500 | 2.0 ms | 4.4 ms | 8.2 ms | 0.0 ms | 14.5 ms | 0 | 0 | 4.5 ms |
| 10 | basyx | 101 | -9.1 ms | -4.7 ms | -4.1 ms | -15.0 ms | -1.5 ms | 101 | 399 | 13.3 ms |
| 10 | adapter | 500 | 35.9 ms | 74.2 ms | 77.1 ms | 1.3 ms | 77.7 ms | 0 | 0 | 13.3 ms |
| 10 | bridge | 500 | 49.1 ms | 67.3 ms | 69.7 ms | 2.7 ms | 72.4 ms | 0 | 0 | 13.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 1.9 ms | 55.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 24.3% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 18.2% |
| **pipeline** | 1000 | 1.9 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 1.9 ms | 56.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 24.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.7% |
| **pipeline** | 500 | 1.8 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.2 ms | 2.2 ms | 3.8 ms | 56.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.1 ms | 2.4% |
| publish | 500 | 0.4 ms | 1.0 ms | 2.0 ms | 21.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 18.4% |
| **pipeline** | 500 | 2.3 ms | 3.7 ms | 5.2 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 35.9 ms — the decomposition accounts for about 6% of the measured latency; the remaining 33.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-06T09:06:34Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | bridge | `ordering-bridge` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.9 ms | 3.1 ms | 5.5 ms | -4.3 ms | 12.8 ms | 2 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 1.7 ms | 4.3 ms | 5.8 ms | 0.0 ms | 12.8 ms | 0 | 0 | 4.5 ms |
| 1 | bridge | 1000 | 2.1 ms | 4.6 ms | 6.7 ms | 0.0 ms | 13.7 ms | 0 | 0 | 4.5 ms |
| 1 | basyx | 500 | 0.8 ms | 1.6 ms | 4.4 ms | 0.0 ms | 7.1 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 500 | 1.6 ms | 2.7 ms | 5.1 ms | 0.0 ms | 8.1 ms | 0 | 0 | 4.4 ms |
| 1 | bridge | 500 | 2.0 ms | 3.0 ms | 5.1 ms | 0.0 ms | 8.1 ms | 0 | 0 | 4.4 ms |
| 10 | basyx | 106 | -8.9 ms | -3.7 ms | -2.1 ms | -17.7 ms | 0.0 ms | 105 | 394 | 12.8 ms |
| 10 | adapter | 500 | 36.5 ms | 57.5 ms | 59.7 ms | 2.1 ms | 61.0 ms | 0 | 0 | 12.8 ms |
| 10 | bridge | 500 | 39.2 ms | 49.6 ms | 51.1 ms | 2.6 ms | 53.2 ms | 0 | 0 | 12.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 1.0 ms | 1.8 ms | 2.5 ms | 56.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 23.7% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 17.3% |
| **pipeline** | 1000 | 1.9 ms | 2.6 ms | 3.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 500 | 1.0 ms | 1.7 ms | 2.0 ms | 56.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 23.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 17.7% |
| **pipeline** | 500 | 1.9 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 2.6 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.5 ms | 2.6% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.5 ms | 21.4% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 18.6% |
| **pipeline** | 500 | 2.2 ms | 3.6 ms | 5.1 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 36.5 ms — the decomposition accounts for about 6% of the measured latency; the remaining 34.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

