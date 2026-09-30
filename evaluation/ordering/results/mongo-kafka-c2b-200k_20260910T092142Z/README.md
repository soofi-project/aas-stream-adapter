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

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:22:39Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0083% | 1/12090 | 344 | 344 | 0/156 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 4.6 ms | 6.8 ms | -19.9 ms | 11.8 ms | 328 | 0 | 7.0 ms |
| 1 | adapter | 1000 | 4483.6 ms | 8359.5 ms | 8724.0 ms | 24.8 ms | 8812.7 ms | 0 | 0 | 7.0 ms |
| 1 | basyx | 500 | -1.7 ms | 1.6 ms | 2.3 ms | -19.4 ms | 3.1 ms | 310 | 0 | 9.6 ms |
| 1 | adapter | 500 | 3050.2 ms | 5021.3 ms | 5202.8 ms | 20.2 ms | 5253.0 ms | 0 | 0 | 9.6 ms |
| 10 | basyx | 156 | -1747.3 ms | -253.8 ms | -54.6 ms | -2907.9 ms | 5.9 ms | 155 | 344 | 1748.9 ms |
| 10 | adapter | 500 | 3172.8 ms | 5724.6 ms | 5928.9 ms | 23.0 ms | 5998.4 ms | 0 | 0 | 1748.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 18.9 ms | 22.8 ms | 25.5 ms | 90.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.7 ms | 2.9 ms | 4.9% |
| store | 1000 | 0.6 ms | 1.3 ms | 2.2 ms | 3.3% |
| **pipeline** | 1000 | 20.8 ms | 25.2 ms | 28.2 ms | 100% |

Pipeline p50 20.8 ms of end-to-end p50 4483.6 ms — the decomposition accounts for about 0% of the measured latency; the remaining 4462.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.9 ms | 1.0% |
| reconstruct | 500 | 18.7 ms | 23.1 ms | 26.4 ms | 91.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.3 ms | 2.3 ms | 4.2% |
| store | 500 | 0.5 ms | 1.0 ms | 2.3 ms | 2.9% |
| **pipeline** | 500 | 20.4 ms | 24.9 ms | 28.8 ms | 100% |

Pipeline p50 20.4 ms of end-to-end p50 3050.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3029.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 0.9% |
| reconstruct | 500 | 17.8 ms | 23.3 ms | 27.7 ms | 92.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.3 ms | 2.1 ms | 4.1% |
| store | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 2.7% |
| **pipeline** | 500 | 19.3 ms | 25.6 ms | 30.2 ms | 100% |

Pipeline p50 19.3 ms of end-to-end p50 3172.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3153.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:24:24Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11476 | 348 | 348 | 0/152 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -10.8 ms | -0.9 ms | 0.6 ms | -41.9 ms | 4.5 ms | 968 | 0 | 17.4 ms |
| 1 | adapter | 1000 | 6270.1 ms | 10631.7 ms | 11026.2 ms | 20.6 ms | 11139.8 ms | 0 | 0 | 17.4 ms |
| 1 | basyx | 500 | -32.1 ms | -7.9 ms | -3.2 ms | -73.1 ms | 0.0 ms | 498 | 0 | 37.7 ms |
| 1 | adapter | 500 | 3182.9 ms | 5438.9 ms | 5637.8 ms | 20.0 ms | 5695.5 ms | 0 | 0 | 37.7 ms |
| 10 | basyx | 152 | -1964.7 ms | -287.2 ms | -47.9 ms | -3321.9 ms | 0.0 ms | 151 | 348 | 1812.0 ms |
| 10 | adapter | 500 | 3056.8 ms | 5627.6 ms | 5839.9 ms | 22.2 ms | 5894.8 ms | 0 | 0 | 1812.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 1000 | 17.8 ms | 21.6 ms | 25.2 ms | 93.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.2 ms | 2.0 ms | 3.5% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.3% |
| **pipeline** | 1000 | 19.0 ms | 23.1 ms | 27.0 ms | 100% |

Pipeline p50 19.0 ms of end-to-end p50 6270.1 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6251.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 17.3 ms | 21.3 ms | 22.6 ms | 93.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.7 ms | 3.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 2.3% |
| **pipeline** | 500 | 18.6 ms | 22.6 ms | 23.9 ms | 100% |

Pipeline p50 18.6 ms of end-to-end p50 3182.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3164.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 17.1 ms | 20.8 ms | 23.9 ms | 92.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 2.0 ms | 3.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 2.4% |
| **pipeline** | 500 | 18.3 ms | 22.3 ms | 25.2 ms | 100% |

Pipeline p50 18.3 ms of end-to-end p50 3056.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3038.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:26:08Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0087% | 1/11476 | 348 | 348 | 0/152 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -51.1 ms | -7.0 ms | -2.7 ms | -96.8 ms | 0.0 ms | 997 | 0 | 56.9 ms |
| 1 | adapter | 1000 | 6484.1 ms | 11754.3 ms | 12199.4 ms | 17.2 ms | 12303.4 ms | 0 | 0 | 56.9 ms |
| 1 | basyx | 500 | -34.1 ms | -12.9 ms | -1.5 ms | -66.7 ms | 0.0 ms | 499 | 0 | 40.0 ms |
| 1 | adapter | 500 | 3252.4 ms | 5563.7 ms | 5775.3 ms | 18.3 ms | 5838.8 ms | 0 | 0 | 40.0 ms |
| 10 | basyx | 152 | -1899.0 ms | -251.2 ms | -87.9 ms | -3307.1 ms | 0.6 ms | 151 | 348 | 1785.1 ms |
| 10 | adapter | 500 | 3068.7 ms | 5600.2 ms | 5867.6 ms | 19.3 ms | 5920.1 ms | 0 | 0 | 1785.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.9 ms | 1.0% |
| reconstruct | 1000 | 18.3 ms | 21.3 ms | 23.1 ms | 93.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.1 ms | 2.5 ms | 3.3% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.6 ms | 2.2% |
| **pipeline** | 1000 | 19.5 ms | 22.8 ms | 25.4 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 6484.1 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6464.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 17.4 ms | 20.8 ms | 23.1 ms | 93.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.7 ms | 3.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 2.4% |
| **pipeline** | 500 | 18.7 ms | 22.4 ms | 24.5 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 3252.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3233.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 1.0% |
| reconstruct | 500 | 17.3 ms | 21.9 ms | 24.5 ms | 92.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.9 ms | 3.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 2.4% |
| **pipeline** | 500 | 18.6 ms | 23.4 ms | 26.7 ms | 100% |

Pipeline p50 18.6 ms of end-to-end p50 3068.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3050.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:27:51Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -121.6 ms | -20.1 ms | -3.8 ms | -175.1 ms | 0.5 ms | 998 | 0 | 126.9 ms |
| 1 | adapter | 1000 | 6585.0 ms | 11409.2 ms | 11829.6 ms | 20.8 ms | 11933.9 ms | 0 | 0 | 126.9 ms |
| 1 | basyx | 500 | -66.4 ms | -17.1 ms | -4.8 ms | -122.6 ms | 1.6 ms | 499 | 0 | 71.5 ms |
| 1 | adapter | 500 | 3314.6 ms | 5744.8 ms | 5957.4 ms | 22.9 ms | 6013.8 ms | 0 | 0 | 71.5 ms |
| 10 | basyx | 135 | -1875.5 ms | -248.8 ms | -148.5 ms | -3293.6 ms | 0.5 ms | 134 | 365 | 1774.1 ms |
| 10 | adapter | 500 | 3077.1 ms | 5596.3 ms | 5840.3 ms | 21.7 ms | 5896.4 ms | 0 | 0 | 1774.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 1000 | 17.4 ms | 20.9 ms | 22.9 ms | 93.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.8 ms | 3.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.3% |
| **pipeline** | 1000 | 18.7 ms | 22.4 ms | 24.4 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 6585.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6566.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 1.0% |
| reconstruct | 500 | 17.4 ms | 20.9 ms | 22.8 ms | 93.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.7 ms | 3.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.7 ms | 2.3% |
| **pipeline** | 500 | 18.7 ms | 22.3 ms | 24.1 ms | 100% |

Pipeline p50 18.7 ms of end-to-end p50 3314.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3295.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.7 ms | 0.9% |
| reconstruct | 500 | 17.3 ms | 20.6 ms | 22.8 ms | 93.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.1 ms | 3.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.6 ms | 2.4% |
| **pipeline** | 500 | 18.5 ms | 22.0 ms | 25.4 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 3077.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3058.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T09:29:34Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0112% | 1/8911 | 366 | 366 | 0/134 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | -352.6 ms | -44.6 ms | -8.2 ms | -673.5 ms | 0.0 ms | 999 | 0 | 356.4 ms |
| 1 | adapter | 1000 | 6588.9 ms | 11853.3 ms | 12340.2 ms | 19.3 ms | 12452.5 ms | 0 | 0 | 356.4 ms |
| 1 | basyx | 500 | -204.7 ms | -31.7 ms | -6.4 ms | -284.7 ms | 0.0 ms | 499 | 0 | 210.0 ms |
| 1 | adapter | 500 | 3205.1 ms | 5702.8 ms | 5936.1 ms | 18.3 ms | 5999.1 ms | 0 | 0 | 210.0 ms |
| 10 | basyx | 134 | -1900.7 ms | -273.4 ms | -141.1 ms | -3288.0 ms | -107.1 ms | 134 | 366 | 1761.2 ms |
| 10 | adapter | 500 | 3130.3 ms | 5669.7 ms | 5914.9 ms | 14.0 ms | 5972.9 ms | 0 | 0 | 1761.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.6 ms | 1.0 ms | 1.0% |
| reconstruct | 1000 | 17.8 ms | 20.9 ms | 23.6 ms | 93.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.6 ms | 1.1 ms | 1.8 ms | 3.4% |
| store | 1000 | 0.4 ms | 0.8 ms | 1.2 ms | 2.3% |
| **pipeline** | 1000 | 19.1 ms | 22.5 ms | 25.2 ms | 100% |

Pipeline p50 19.1 ms of end-to-end p50 6588.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 6569.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 1.0% |
| reconstruct | 500 | 17.4 ms | 20.6 ms | 22.1 ms | 93.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.6 ms | 3.2% |
| store | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 2.2% |
| **pipeline** | 500 | 18.5 ms | 21.9 ms | 23.4 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 3205.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3186.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.8 ms | 1.0% |
| reconstruct | 500 | 17.3 ms | 20.7 ms | 22.8 ms | 93.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.6 ms | 1.2 ms | 2.8 ms | 3.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.5 ms | 2.4% |
| **pipeline** | 500 | 18.5 ms | 22.3 ms | 24.3 ms | 100% |

Pipeline p50 18.5 ms of end-to-end p50 3130.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3111.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

