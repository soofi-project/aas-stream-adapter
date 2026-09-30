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

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:00:09Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0242% | 3/12403 | 342 | 342 | 0/158 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 5.2 ms | 9.2 ms | 0.0 ms | 37.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 2.2 ms | 4.3 ms | 8.6 ms | 0.0 ms | 23.5 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 1.4 ms | 3.3 ms | 7.1 ms | -6.1 ms | 7.8 ms | 4 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.7 ms | 4.2 ms | 7.5 ms | -3.5 ms | 9.8 ms | 2 | 0 | 3.6 ms |
| 10 | basyx | 158 | -5.2 ms | 36.8 ms | 51.8 ms | -11.7 ms | 55.3 ms | 143 | 342 | 9.1 ms |
| 10 | adapter | 500 | 21.2 ms | 31.0 ms | 33.3 ms | 1.0 ms | 36.3 ms | 0 | 0 | 9.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.1 ms | 43.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.5 ms | 2.0 ms | 34.6% |
| store | 1000 | 0.5 ms | 1.0 ms | 1.7 ms | 20.8% |
| **pipeline** | 1000 | 2.4 ms | 4.0 ms | 4.9 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 2.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.1 ms | 49.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.4 ms | 30.2% |
| store | 500 | 0.4 ms | 0.5 ms | 0.8 ms | 18.8% |
| **pipeline** | 500 | 2.0 ms | 2.7 ms | 4.2 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.3% |
| reconstruct | 500 | 1.3 ms | 2.6 ms | 3.8 ms | 45.9% |
| handoff | 500 | 0.0 ms | 1.1 ms | 2.0 ms | 6.7% |
| publish | 500 | 0.8 ms | 1.8 ms | 2.8 ms | 27.0% |
| store | 500 | 0.6 ms | 1.1 ms | 1.5 ms | 19.1% |
| **pipeline** | 500 | 3.1 ms | 5.2 ms | 7.9 ms | 100% |

Pipeline p50 3.1 ms of end-to-end p50 21.2 ms — the decomposition accounts for about 15% of the measured latency; the remaining 18.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:01:29Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9591 | 361 | 361 | 0/139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 3.5 ms | 6.9 ms | 0.0 ms | 9.0 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.7 ms | 4.1 ms | 7.1 ms | 0.0 ms | 11.2 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.0 ms | 2.4 ms | 5.1 ms | -0.5 ms | 6.8 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.6 ms | 3.4 ms | 5.9 ms | -0.5 ms | 6.8 ms | 1 | 0 | 3.6 ms |
| 10 | basyx | 139 | -5.4 ms | -2.8 ms | -0.8 ms | -13.0 ms | 0.0 ms | 138 | 361 | 8.2 ms |
| 10 | adapter | 500 | 108.4 ms | 148.1 ms | 151.6 ms | 0.0 ms | 153.7 ms | 0 | 0 | 8.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.6 ms | 2.1 ms | 52.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.9 ms | 1.5 ms | 28.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 16.9% |
| **pipeline** | 1000 | 1.9 ms | 2.8 ms | 4.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.9 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.8 ms | 2.4 ms | 28.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 15.8% |
| **pipeline** | 500 | 1.7 ms | 2.5 ms | 4.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 50.5% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.2 ms | 5.2% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.4 ms | 25.5% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 17.5% |
| **pipeline** | 500 | 2.1 ms | 3.3 ms | 4.7 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 108.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 106.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:02:44Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0235% | 2/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.2 ms | 5.4 ms | -1.9 ms | 14.1 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.1 ms | 6.3 ms | -1.4 ms | 14.7 ms | 2 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.9 ms | 1.9 ms | 4.5 ms | -1.4 ms | 7.1 ms | 3 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.6 ms | 2.7 ms | 5.4 ms | -0.5 ms | 8.4 ms | 1 | 0 | 3.7 ms |
| 10 | basyx | 131 | -6.1 ms | -2.6 ms | 3.1 ms | -11.4 ms | 5.4 ms | 128 | 369 | 8.5 ms |
| 10 | adapter | 500 | 128.0 ms | 191.0 ms | 193.9 ms | 1.6 ms | 194.8 ms | 0 | 0 | 8.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 1000 | 0.9 ms | 1.5 ms | 1.9 ms | 53.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.1 ms | 28.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 16.4% |
| **pipeline** | 1000 | 1.8 ms | 2.5 ms | 3.8 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.6 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.7 ms | 0.9 ms | 27.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 16.1% |
| **pipeline** | 500 | 1.7 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.5 ms | 49.9% |
| handoff | 500 | 0.0 ms | 0.8 ms | 2.4 ms | 5.7% |
| publish | 500 | 0.5 ms | 1.4 ms | 2.5 ms | 25.7% |
| store | 500 | 0.4 ms | 0.7 ms | 1.8 ms | 17.5% |
| **pipeline** | 500 | 2.2 ms | 3.9 ms | 5.8 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 128.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 125.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:04:00Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7381 | 378 | 378 | 0/122 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.8 ms | 3.2 ms | 6.4 ms | -1.6 ms | 9.0 ms | 4 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.6 ms | 4.1 ms | 7.1 ms | -1.2 ms | 10.1 ms | 2 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.6 ms | 4.2 ms | 7.2 ms | -4.3 ms | 9.4 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.7 ms | 5.2 ms | 7.6 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 122 | -5.9 ms | -2.6 ms | -0.5 ms | -20.0 ms | 0.0 ms | 121 | 378 | 8.5 ms |
| 10 | adapter | 500 | 111.4 ms | 156.3 ms | 162.7 ms | 0.0 ms | 163.6 ms | 0 | 0 | 8.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 1000 | 0.9 ms | 1.5 ms | 1.7 ms | 54.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.8 ms | 1.8 ms | 27.4% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 16.2% |
| **pipeline** | 1000 | 1.7 ms | 2.5 ms | 4.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.6 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 27.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.8 ms | 16.6% |
| **pipeline** | 500 | 1.7 ms | 2.4 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.7 ms | 52.0% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 4.2% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 25.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 17.6% |
| **pipeline** | 500 | 2.0 ms | 3.1 ms | 4.6 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 111.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 109.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:05:15Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0235% | 2/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.8 ms | 2.6 ms | 5.6 ms | -3.2 ms | 10.4 ms | 3 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.9 ms | 6.6 ms | -0.5 ms | 10.9 ms | 1 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.6 ms | 1.9 ms | 4.9 ms | -8.7 ms | 9.6 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.6 ms | 3.2 ms | 6.3 ms | 0.0 ms | 10.4 ms | 0 | 0 | 3.7 ms |
| 10 | basyx | 131 | -6.0 ms | -2.9 ms | -1.0 ms | -14.3 ms | -1.0 ms | 131 | 369 | 8.7 ms |
| 10 | adapter | 500 | 109.5 ms | 183.7 ms | 184.9 ms | 2.9 ms | 185.3 ms | 0 | 0 | 8.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 1000 | 0.9 ms | 1.5 ms | 3.0 ms | 55.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 0.9 ms | 26.7% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 15.5% |
| **pipeline** | 1000 | 1.7 ms | 2.4 ms | 4.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 1.9 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 26.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 16.3% |
| **pipeline** | 500 | 1.8 ms | 2.5 ms | 3.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.3 ms | 50.9% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.9 ms | 4.8% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.8 ms | 25.5% |
| store | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 17.5% |
| **pipeline** | 500 | 2.1 ms | 3.6 ms | 4.4 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 109.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 107.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

