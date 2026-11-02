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

## mongo-kafka-c2b-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T08:53:00Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11325 | 349 | 349 | 0/151 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.8 ms | 4.7 ms | 7.6 ms | -0.5 ms | 9.6 ms | 1 | 0 | 3.5 ms |
| 1 | adapter | 1000 | 2.0 ms | 4.0 ms | 7.5 ms | -0.5 ms | 9.1 ms | 1 | 0 | 3.5 ms |
| 1 | basyx | 500 | 1.4 ms | 2.9 ms | 5.1 ms | -1.1 ms | 7.1 ms | 2 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.6 ms | 3.6 ms | 6.0 ms | -0.6 ms | 8.4 ms | 2 | 0 | 3.6 ms |
| 10 | basyx | 151 | -4.8 ms | 5.0 ms | 43.2 ms | -12.9 ms | 49.1 ms | 139 | 349 | 9.0 ms |
| 10 | adapter | 500 | 23.6 ms | 36.2 ms | 38.9 ms | 1.1 ms | 45.2 ms | 0 | 0 | 9.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.8 ms | 46.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.6 ms | 1.2 ms | 1.5 ms | 29.9% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 21.6% |
| **pipeline** | 1000 | 2.2 ms | 3.2 ms | 4.5 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 3.1 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 1.5 ms | 25.7% |
| store | 500 | 0.4 ms | 0.5 ms | 1.0 ms | 19.5% |
| **pipeline** | 500 | 1.9 ms | 2.6 ms | 4.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.4 ms | 3.1 ms | 49.5% |
| handoff | 500 | 0.0 ms | 0.9 ms | 1.6 ms | 5.0% |
| publish | 500 | 0.6 ms | 1.3 ms | 2.0 ms | 23.5% |
| store | 500 | 0.5 ms | 1.1 ms | 1.7 ms | 20.6% |
| **pipeline** | 500 | 2.7 ms | 4.6 ms | 5.4 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 23.6 ms — the decomposition accounts for about 11% of the measured latency; the remaining 20.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T08:54:18Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7750 | 375 | 375 | 0/125 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 3.1 ms | 5.7 ms | -0.5 ms | 36.0 ms | 3 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.7 ms | 6.3 ms | -0.5 ms | 8.5 ms | 1 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.8 ms | 1.5 ms | 4.2 ms | -0.9 ms | 12.3 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.3 ms | 2.8 ms | 5.4 ms | 0.0 ms | 12.3 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 125 | -6.0 ms | -3.1 ms | -1.6 ms | -16.9 ms | -0.5 ms | 125 | 375 | 9.4 ms |
| 10 | adapter | 500 | 63.9 ms | 82.7 ms | 85.0 ms | 2.1 ms | 87.3 ms | 0 | 0 | 9.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 2.3 ms | 55.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 24.1% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 18.3% |
| **pipeline** | 1000 | 1.8 ms | 2.6 ms | 4.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.6 ms | 58.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 23.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 17.0% |
| **pipeline** | 500 | 1.6 ms | 2.2 ms | 3.4 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 55.5% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.0 ms | 2.7% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 21.9% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 18.6% |
| **pipeline** | 500 | 1.9 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 63.9 ms — the decomposition accounts for about 3% of the measured latency; the remaining 62.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T08:55:33Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0239% | 2/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.7 ms | 2.4 ms | 5.0 ms | -2.6 ms | 7.5 ms | 4 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.7 ms | 5.8 ms | -1.1 ms | 13.8 ms | 3 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.6 ms | 2.3 ms | 5.0 ms | -1.2 ms | 8.3 ms | 2 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.5 ms | 3.1 ms | 5.9 ms | -0.5 ms | 7.5 ms | 1 | 0 | 3.6 ms |
| 10 | basyx | 130 | -6.4 ms | -2.9 ms | 1.1 ms | -21.3 ms | 2.1 ms | 126 | 370 | 9.3 ms |
| 10 | adapter | 500 | 93.0 ms | 127.9 ms | 129.1 ms | 1.7 ms | 130.5 ms | 0 | 0 | 9.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.9 ms | 58.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.0 ms | 22.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 16.9% |
| **pipeline** | 1000 | 1.6 ms | 2.3 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 1.9 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.8 ms | 23.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 17.1% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.4 ms | 56.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.6% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 21.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.2% |
| **pipeline** | 500 | 1.9 ms | 3.3 ms | 4.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 93.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 91.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T08:56:48Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8911 | 366 | 366 | 0/134 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.6 ms | 2.0 ms | 3.9 ms | -2.5 ms | 6.2 ms | 5 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.5 ms | 3.1 ms | 5.0 ms | -0.9 ms | 6.8 ms | 1 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.1 ms | 3.8 ms | -3.6 ms | 8.8 ms | 3 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.4 ms | 2.9 ms | 4.8 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 134 | -6.2 ms | -1.1 ms | 14.3 ms | -12.1 ms | 15.7 ms | 128 | 366 | 8.6 ms |
| 10 | adapter | 500 | 119.8 ms | 178.0 ms | 179.8 ms | 1.8 ms | 181.1 ms | 0 | 0 | 8.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 1.9 ms | 57.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.6 ms | 1.8 ms | 23.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 17.0% |
| **pipeline** | 1000 | 1.6 ms | 2.4 ms | 3.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.7 ms | 59.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 22.1% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 16.6% |
| **pipeline** | 500 | 1.6 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 3.1 ms | 56.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.9 ms | 2.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 21.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.7% |
| **pipeline** | 500 | 1.8 ms | 3.0 ms | 4.3 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 119.8 ms — the decomposition accounts for about 2% of the measured latency; the remaining 117.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T08:58:02Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8778 | 367 | 367 | 0/133 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.5 ms | 3.5 ms | -1.5 ms | 5.6 ms | 5 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 2.9 ms | 4.5 ms | -1.0 ms | 8.3 ms | 1 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 3.1 ms | -1.1 ms | 6.6 ms | 1 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.4 ms | 3.1 ms | 4.3 ms | -1.0 ms | 7.6 ms | 2 | 0 | 3.9 ms |
| 10 | basyx | 133 | -6.5 ms | -2.8 ms | 0.5 ms | -12.1 ms | 1.2 ms | 130 | 367 | 8.9 ms |
| 10 | adapter | 500 | 89.6 ms | 132.9 ms | 134.8 ms | 0.0 ms | 135.6 ms | 0 | 0 | 8.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.5 ms | 1.7 ms | 58.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.6 ms | 1.7 ms | 22.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 16.9% |
| **pipeline** | 1000 | 1.6 ms | 2.3 ms | 3.6 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.7 ms | 58.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 21.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 17.1% |
| **pipeline** | 500 | 1.6 ms | 2.3 ms | 3.5 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 58.0% |
| handoff | 500 | 0.0 ms | 0.2 ms | 1.1 ms | 1.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.3 ms | 20.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 18.1% |
| **pipeline** | 500 | 1.7 ms | 2.8 ms | 4.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 89.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 88.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

