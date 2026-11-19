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

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:32:35Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/45150 | 199 | 199 | 0/301 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0236% | 3/12720 | 340 | 340 | 0/160 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0235% | 2/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2957% | 44/14878 | 327 | 327 | 0/173 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 3.4 ms | 8.4 ms | 11.2 ms | 0.0 ms | 17.6 ms | 0 | 0 | 4.9 ms |
| 1 | adapter | 1000 | 3.1 ms | 6.2 ms | 8.8 ms | -7.8 ms | 11.2 ms | 3 | 0 | 4.9 ms |
| 1 | basyx | 500 | 2.1 ms | 4.3 ms | 7.2 ms | -0.8 ms | 8.4 ms | 2 | 0 | 4.6 ms |
| 1 | adapter | 500 | 2.2 ms | 4.3 ms | 7.1 ms | -1.3 ms | 9.3 ms | 2 | 0 | 4.6 ms |
| 2 | basyx | 301 | 1.4 ms | 3.5 ms | 18.5 ms | -4.1 ms | 30.8 ms | 64 | 199 | 4.9 ms |
| 2 | adapter | 500 | 2.7 ms | 4.8 ms | 19.0 ms | 0.5 ms | 30.8 ms | 0 | 0 | 4.9 ms |
| 5 | basyx | 128 | -2.4 ms | 23.2 ms | 39.4 ms | -14.2 ms | 41.8 ms | 109 | 372 | 9.0 ms |
| 5 | adapter | 500 | 8.7 ms | 83.5 ms | 89.2 ms | -2.0 ms | 93.3 ms | 2 | 0 | 9.0 ms |
| 10 | basyx | 160 | -6.0 ms | 15.3 ms | 39.3 ms | -18.5 ms | 40.0 ms | 144 | 340 | 10.1 ms |
| 10 | adapter | 500 | 77.0 ms | 215.0 ms | 231.0 ms | 3.4 ms | 234.9 ms | 0 | 0 | 10.1 ms |
| 20 | basyx | 131 | -13.0 ms | 32.3 ms | 34.2 ms | -21.7 ms | 35.3 ms | 114 | 369 | 17.5 ms |
| 20 | adapter | 500 | 188.3 ms | 301.1 ms | 316.3 ms | 2.4 ms | 319.0 ms | 0 | 0 | 17.5 ms |
| 50 | basyx | 173 | -20.8 ms | 29.9 ms | 36.6 ms | -37.7 ms | 37.9 ms | 151 | 327 | 27.9 ms |
| 50 | adapter | 500 | 268.5 ms | 378.0 ms | 386.4 ms | 2.1 ms | 388.9 ms | 0 | 0 | 27.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.3 ms | 1.5% |
| reconstruct | 1000 | 1.3 ms | 2.4 ms | 3.6 ms | 40.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 1.1 ms | 2.0 ms | 4.6 ms | 33.5% |
| store | 1000 | 0.8 ms | 1.6 ms | 2.9 ms | 24.3% |
| **pipeline** | 1000 | 3.4 ms | 5.8 ms | 8.8 ms | 100% |

Pipeline p50 3.4 ms of end-to-end p50 3.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 2.4 ms | 47.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.8 ms | 1.1 ms | 2.1 ms | 30.1% |
| store | 500 | 0.5 ms | 0.8 ms | 1.2 ms | 21.0% |
| **pipeline** | 500 | 2.5 ms | 3.6 ms | 5.5 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 2.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.7% |
| reconstruct | 500 | 1.3 ms | 2.3 ms | 2.9 ms | 45.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.3 ms | 3.1% |
| publish | 500 | 0.8 ms | 1.2 ms | 1.7 ms | 27.5% |
| store | 500 | 0.7 ms | 1.0 ms | 1.4 ms | 21.9% |
| **pipeline** | 500 | 3.0 ms | 4.3 ms | 17.7 ms | 100% |

Pipeline p50 3.0 ms of end-to-end p50 2.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.6% |
| reconstruct | 500 | 1.7 ms | 3.2 ms | 5.0 ms | 46.4% |
| handoff | 500 | 0.0 ms | 1.2 ms | 12.8 ms | 6.8% |
| publish | 500 | 0.8 ms | 2.1 ms | 4.2 ms | 24.5% |
| store | 500 | 0.7 ms | 1.4 ms | 2.8 ms | 20.7% |
| **pipeline** | 500 | 3.8 ms | 7.0 ms | 54.3 ms | 100% |

Pipeline p50 3.8 ms of end-to-end p50 8.7 ms — the decomposition accounts for about 44% of the measured latency; the remaining 4.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.4% |
| reconstruct | 500 | 1.6 ms | 3.1 ms | 4.0 ms | 49.8% |
| handoff | 500 | 0.0 ms | 1.1 ms | 4.3 ms | 5.7% |
| publish | 500 | 0.7 ms | 1.6 ms | 3.4 ms | 23.0% |
| store | 500 | 0.6 ms | 1.3 ms | 2.6 ms | 20.1% |
| **pipeline** | 500 | 3.3 ms | 6.1 ms | 13.3 ms | 100% |

Pipeline p50 3.3 ms of end-to-end p50 77.0 ms — the decomposition accounts for about 4% of the measured latency; the remaining 73.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.7 ms | 3.7 ms | 50.7% |
| handoff | 500 | 0.0 ms | 1.2 ms | 3.0 ms | 5.3% |
| publish | 500 | 0.6 ms | 1.6 ms | 3.2 ms | 22.6% |
| store | 500 | 0.5 ms | 1.1 ms | 4.0 ms | 20.1% |
| **pipeline** | 500 | 2.7 ms | 5.5 ms | 8.1 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 188.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 185.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.9 ms | 4.9 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.9 ms | 3.9 ms | 4.3% |
| publish | 500 | 0.5 ms | 1.6 ms | 3.5 ms | 22.1% |
| store | 500 | 0.4 ms | 1.3 ms | 2.4 ms | 19.8% |
| **pipeline** | 500 | 2.2 ms | 6.2 ms | 10.2 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 268.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 266.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:35:07Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37128 | 227 | 227 | 0/273 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0096% | 1/10440 | 355 | 355 | 0/145 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0275% | 2/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2433% | 23/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.7 ms | 4.6 ms | 7.5 ms | -15.0 ms | 11.7 ms | 7 | 0 | 4.6 ms |
| 1 | adapter | 1000 | 2.1 ms | 5.2 ms | 7.6 ms | -7.1 ms | 10.6 ms | 4 | 0 | 4.6 ms |
| 1 | basyx | 500 | 1.8 ms | 4.0 ms | 6.9 ms | -1.3 ms | 11.0 ms | 2 | 0 | 4.7 ms |
| 1 | adapter | 500 | 2.3 ms | 5.2 ms | 8.3 ms | 0.0 ms | 10.3 ms | 0 | 0 | 4.7 ms |
| 2 | basyx | 273 | 0.5 ms | 2.0 ms | 2.8 ms | -7.2 ms | 5.3 ms | 79 | 227 | 5.4 ms |
| 2 | adapter | 500 | 2.9 ms | 5.6 ms | 6.9 ms | -2.8 ms | 10.5 ms | 2 | 0 | 5.4 ms |
| 5 | basyx | 120 | -2.3 ms | -0.5 ms | 1.2 ms | -25.6 ms | 4.4 ms | 115 | 380 | 7.4 ms |
| 5 | adapter | 500 | 5.5 ms | 10.2 ms | 11.9 ms | -18.8 ms | 14.9 ms | 9 | 0 | 7.4 ms |
| 10 | basyx | 145 | -6.7 ms | -2.6 ms | 0.0 ms | -14.1 ms | 1.4 ms | 143 | 355 | 10.4 ms |
| 10 | adapter | 500 | 217.5 ms | 283.6 ms | 285.7 ms | 2.0 ms | 287.2 ms | 0 | 0 | 10.4 ms |
| 20 | basyx | 121 | -15.1 ms | -7.0 ms | 2.3 ms | -28.8 ms | 3.1 ms | 118 | 379 | 17.9 ms |
| 20 | adapter | 500 | 338.6 ms | 419.5 ms | 425.1 ms | 3.1 ms | 426.8 ms | 0 | 0 | 17.9 ms |
| 50 | basyx | 138 | -64.9 ms | -27.6 ms | -14.5 ms | -97.1 ms | -12.0 ms | 138 | 362 | 67.5 ms |
| 50 | adapter | 500 | 356.8 ms | 489.2 ms | 500.3 ms | 3.6 ms | 503.9 ms | 0 | 0 | 67.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 1.1 ms | 2.2 ms | 3.8 ms | 52.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.6 ms | 0.9 ms | 2.2 ms | 25.3% |
| store | 1000 | 0.4 ms | 0.7 ms | 3.3 ms | 19.7% |
| **pipeline** | 1000 | 2.3 ms | 3.9 ms | 6.2 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.1% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 4.1 ms | 52.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 1.0 ms | 2.8 ms | 25.5% |
| store | 500 | 0.5 ms | 0.8 ms | 1.5 ms | 20.2% |
| **pipeline** | 500 | 2.5 ms | 4.2 ms | 6.0 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 2.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.9% |
| reconstruct | 500 | 1.4 ms | 2.5 ms | 4.0 ms | 50.4% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.1 ms | 3.2% |
| publish | 500 | 0.7 ms | 1.1 ms | 1.9 ms | 24.4% |
| store | 500 | 0.5 ms | 0.9 ms | 2.0 ms | 20.2% |
| **pipeline** | 500 | 2.9 ms | 4.3 ms | 6.0 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 1.3 ms | 2.4 ms | 4.1 ms | 52.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.5 ms | 3.9% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.8 ms | 22.7% |
| store | 500 | 0.5 ms | 1.0 ms | 1.7 ms | 19.7% |
| **pipeline** | 500 | 2.7 ms | 4.4 ms | 6.0 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 48% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.5 ms | 3.8 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.8 ms | 2.8 ms | 4.9% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.7 ms | 22.0% |
| store | 500 | 0.5 ms | 1.0 ms | 2.8 ms | 19.6% |
| **pipeline** | 500 | 2.7 ms | 4.9 ms | 7.0 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 217.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 214.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.6 ms | 3.5 ms | 51.5% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.4 ms | 4.3% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.9 ms | 22.0% |
| store | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 20.9% |
| **pipeline** | 500 | 2.4 ms | 4.8 ms | 6.4 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 338.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 336.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.6 ms | 4.6 ms | 52.5% |
| handoff | 500 | 0.0 ms | 1.3 ms | 3.2 ms | 4.7% |
| publish | 500 | 0.4 ms | 1.4 ms | 3.1 ms | 22.2% |
| store | 500 | 0.4 ms | 1.0 ms | 3.1 ms | 19.4% |
| **pipeline** | 500 | 2.0 ms | 5.9 ms | 7.9 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 356.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 354.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:37:34Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37950 | 224 | 224 | 0/276 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0109% | 1/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0127% | 1/7875 | 374 | 374 | 0/126 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0559% | 6/10731 | 353 | 353 | 0/147 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.7 ms | 3.2 ms | 6.1 ms | -1.1 ms | 10.9 ms | 2 | 0 | 4.6 ms |
| 1 | adapter | 1000 | 2.3 ms | 4.4 ms | 6.6 ms | -1.1 ms | 10.4 ms | 1 | 0 | 4.6 ms |
| 1 | basyx | 500 | 1.6 ms | 2.6 ms | 6.0 ms | 0.0 ms | 8.6 ms | 0 | 0 | 4.6 ms |
| 1 | adapter | 500 | 2.1 ms | 4.1 ms | 6.5 ms | 0.0 ms | 8.6 ms | 0 | 0 | 4.6 ms |
| 2 | basyx | 276 | -0.5 ms | 1.3 ms | 2.1 ms | -6.6 ms | 4.1 ms | 138 | 224 | 4.6 ms |
| 2 | adapter | 500 | 2.4 ms | 4.8 ms | 6.3 ms | -0.5 ms | 7.9 ms | 1 | 0 | 4.6 ms |
| 5 | basyx | 116 | -2.8 ms | -0.9 ms | 3.6 ms | -14.6 ms | 4.7 ms | 111 | 384 | 8.1 ms |
| 5 | adapter | 500 | 6.7 ms | 15.1 ms | 17.6 ms | -2.1 ms | 19.4 ms | 2 | 0 | 8.1 ms |
| 10 | basyx | 136 | -7.2 ms | -2.6 ms | 0.6 ms | -17.6 ms | 1.8 ms | 133 | 364 | 10.9 ms |
| 10 | adapter | 500 | 231.9 ms | 305.1 ms | 307.2 ms | 2.1 ms | 308.7 ms | 0 | 0 | 10.9 ms |
| 20 | basyx | 126 | -16.5 ms | -7.9 ms | -5.9 ms | -26.5 ms | 2.6 ms | 125 | 374 | 18.9 ms |
| 20 | adapter | 500 | 300.0 ms | 386.0 ms | 395.8 ms | 0.0 ms | 397.2 ms | 0 | 0 | 18.9 ms |
| 50 | basyx | 147 | -109.5 ms | -45.8 ms | -20.6 ms | -147.6 ms | -16.2 ms | 147 | 353 | 118.2 ms |
| 50 | adapter | 500 | 251.4 ms | 389.9 ms | 399.9 ms | 4.2 ms | 403.4 ms | 0 | 0 | 118.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 1.3 ms | 2.3 ms | 3.0 ms | 52.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.6 ms | 1.0 ms | 1.4 ms | 25.1% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.0 ms | 19.8% |
| **pipeline** | 1000 | 2.5 ms | 4.0 ms | 4.9 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 2.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.1% |
| reconstruct | 500 | 1.2 ms | 2.2 ms | 2.5 ms | 53.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 25.3% |
| store | 500 | 0.4 ms | 0.7 ms | 0.8 ms | 19.0% |
| **pipeline** | 500 | 2.4 ms | 3.7 ms | 4.5 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 2.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 3.4 ms | 53.8% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.6 ms | 1.6% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.9 ms | 23.5% |
| store | 500 | 0.4 ms | 0.7 ms | 1.3 ms | 19.3% |
| **pipeline** | 500 | 2.3 ms | 3.6 ms | 5.4 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.4 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.5% |
| reconstruct | 500 | 1.4 ms | 2.5 ms | 3.5 ms | 50.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.0 ms | 4.8% |
| publish | 500 | 0.6 ms | 1.2 ms | 3.1 ms | 23.3% |
| store | 500 | 0.5 ms | 1.0 ms | 1.5 ms | 19.5% |
| **pipeline** | 500 | 2.9 ms | 4.5 ms | 8.0 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 6.7 ms — the decomposition accounts for about 43% of the measured latency; the remaining 3.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.3 ms | 2.5 ms | 3.0 ms | 51.4% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.3 ms | 4.6% |
| publish | 500 | 0.6 ms | 1.3 ms | 2.5 ms | 22.5% |
| store | 500 | 0.5 ms | 1.0 ms | 1.7 ms | 20.1% |
| **pipeline** | 500 | 2.8 ms | 4.5 ms | 7.3 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 231.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 229.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.2 ms | 3.3 ms | 56.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.6 ms | 2.9% |
| publish | 500 | 0.3 ms | 1.0 ms | 2.2 ms | 20.8% |
| store | 500 | 0.3 ms | 0.8 ms | 1.7 ms | 18.7% |
| **pipeline** | 500 | 1.9 ms | 4.1 ms | 5.6 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 300.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 298.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 2.8 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 2.8% |
| publish | 500 | 0.5 ms | 0.9 ms | 2.1 ms | 21.8% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 19.9% |
| **pipeline** | 500 | 2.1 ms | 3.6 ms | 5.9 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 251.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 249.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:39:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/35778 | 232 | 232 | 0/268 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9045 | 365 | 365 | 0/135 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0570% | 5/8778 | 367 | 367 | 0/133 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0486% | 9/18528 | 307 | 307 | 0/193 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.2 ms | 2.2 ms | 2.7 ms | 0.0 ms | 6.4 ms | 0 | 0 | 4.4 ms |
| 1 | adapter | 1000 | 1.9 ms | 3.2 ms | 3.9 ms | 0.0 ms | 7.2 ms | 0 | 0 | 4.4 ms |
| 1 | basyx | 500 | 1.2 ms | 2.2 ms | 2.6 ms | -1.3 ms | 4.2 ms | 1 | 0 | 4.3 ms |
| 1 | adapter | 500 | 1.8 ms | 3.2 ms | 3.8 ms | 0.0 ms | 5.7 ms | 0 | 0 | 4.3 ms |
| 2 | basyx | 268 | 0.5 ms | 1.5 ms | 2.0 ms | -7.2 ms | 2.3 ms | 79 | 232 | 5.1 ms |
| 2 | adapter | 500 | 2.7 ms | 4.4 ms | 5.2 ms | -2.1 ms | 9.0 ms | 2 | 0 | 5.1 ms |
| 5 | basyx | 135 | -3.1 ms | -1.5 ms | 0.0 ms | -10.9 ms | 0.0 ms | 133 | 365 | 7.7 ms |
| 5 | adapter | 500 | 5.5 ms | 14.6 ms | 19.8 ms | -1.5 ms | 23.4 ms | 3 | 0 | 7.7 ms |
| 10 | basyx | 144 | -7.0 ms | -4.1 ms | -2.8 ms | -18.3 ms | -2.2 ms | 144 | 356 | 9.8 ms |
| 10 | adapter | 500 | 148.1 ms | 209.0 ms | 210.6 ms | 2.0 ms | 212.4 ms | 0 | 0 | 9.8 ms |
| 20 | basyx | 133 | -29.4 ms | -13.9 ms | -7.3 ms | -42.1 ms | -3.7 ms | 133 | 367 | 33.0 ms |
| 20 | adapter | 500 | 322.7 ms | 439.9 ms | 455.5 ms | 0.5 ms | 458.2 ms | 0 | 0 | 33.0 ms |
| 50 | basyx | 193 | -97.1 ms | -28.5 ms | -11.4 ms | -129.0 ms | -10.3 ms | 193 | 307 | 102.9 ms |
| 50 | adapter | 500 | 373.9 ms | 486.0 ms | 497.8 ms | 3.3 ms | 502.7 ms | 0 | 0 | 102.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 1000 | 1.1 ms | 1.9 ms | 2.3 ms | 55.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.8 ms | 0.9 ms | 24.9% |
| store | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 17.9% |
| **pipeline** | 1000 | 2.1 ms | 3.0 ms | 3.5 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 2.2 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 24.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 18.0% |
| **pipeline** | 500 | 2.1 ms | 3.1 ms | 4.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.8% |
| reconstruct | 500 | 1.2 ms | 2.2 ms | 3.0 ms | 52.0% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 2.8% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 24.4% |
| store | 500 | 0.5 ms | 0.7 ms | 1.0 ms | 19.0% |
| **pipeline** | 500 | 2.5 ms | 3.6 ms | 4.5 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.7% |
| reconstruct | 500 | 1.3 ms | 2.4 ms | 2.9 ms | 52.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.8 ms | 3.5% |
| publish | 500 | 0.5 ms | 1.2 ms | 2.2 ms | 23.1% |
| store | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 19.1% |
| **pipeline** | 500 | 2.6 ms | 4.1 ms | 6.1 ms | 100% |

Pipeline p50 2.6 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 47% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.2 ms | 2.2 ms | 2.6 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 2.9% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.3 ms | 21.6% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 19.5% |
| **pipeline** | 500 | 2.3 ms | 3.6 ms | 4.1 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 148.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 145.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.7 ms | 3.8 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.0 ms | 3.8% |
| publish | 500 | 0.5 ms | 1.3 ms | 3.3 ms | 22.1% |
| store | 500 | 0.4 ms | 1.0 ms | 1.8 ms | 19.6% |
| **pipeline** | 500 | 2.3 ms | 5.4 ms | 7.0 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 322.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 320.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.8 ms | 4.8 ms | 54.7% |
| handoff | 500 | 0.0 ms | 0.6 ms | 2.6 ms | 2.9% |
| publish | 500 | 0.4 ms | 1.7 ms | 3.1 ms | 21.6% |
| store | 500 | 0.4 ms | 1.2 ms | 2.7 ms | 19.6% |
| **pipeline** | 500 | 2.0 ms | 6.4 ms | 9.9 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 373.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 371.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:42:23Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0145% | 1/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0218% | 2/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0353% | 2/5671 | 393 | 393 | 0/107 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1060% | 12/11325 | 349 | 349 | 0/151 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.5 ms | 3.1 ms | 5.2 ms | -10.5 ms | 17.4 ms | 12 | 0 | 4.6 ms |
| 1 | adapter | 1000 | 2.2 ms | 4.7 ms | 6.9 ms | -9.5 ms | 20.7 ms | 7 | 0 | 4.6 ms |
| 1 | basyx | 500 | 1.5 ms | 3.6 ms | 5.3 ms | -3.7 ms | 8.2 ms | 5 | 0 | 4.6 ms |
| 1 | adapter | 500 | 2.1 ms | 4.5 ms | 7.1 ms | -3.0 ms | 10.3 ms | 4 | 0 | 4.6 ms |
| 2 | basyx | 275 | -0.5 ms | 1.5 ms | 2.1 ms | -5.1 ms | 2.7 ms | 144 | 225 | 4.7 ms |
| 2 | adapter | 500 | 2.4 ms | 4.4 ms | 5.7 ms | -1.1 ms | 6.5 ms | 3 | 0 | 4.7 ms |
| 5 | basyx | 118 | -2.6 ms | -1.1 ms | 0.0 ms | -9.5 ms | 0.8 ms | 115 | 382 | 7.1 ms |
| 5 | adapter | 500 | 5.5 ms | 9.6 ms | 11.7 ms | -0.6 ms | 15.3 ms | 1 | 0 | 7.1 ms |
| 10 | basyx | 136 | -6.8 ms | -3.5 ms | -2.1 ms | -15.0 ms | -1.1 ms | 136 | 364 | 10.4 ms |
| 10 | adapter | 500 | 193.9 ms | 252.1 ms | 255.2 ms | 2.5 ms | 256.6 ms | 0 | 0 | 10.4 ms |
| 20 | basyx | 107 | -15.4 ms | -6.7 ms | -1.0 ms | -30.8 ms | 1.0 ms | 106 | 393 | 18.8 ms |
| 20 | adapter | 500 | 320.6 ms | 428.1 ms | 436.7 ms | 3.8 ms | 437.9 ms | 0 | 0 | 18.8 ms |
| 50 | basyx | 151 | -133.0 ms | -45.1 ms | -20.2 ms | -183.1 ms | -19.7 ms | 151 | 349 | 135.9 ms |
| 50 | adapter | 500 | 425.0 ms | 489.6 ms | 508.1 ms | 3.8 ms | 515.0 ms | 0 | 0 | 135.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.3 ms | 2.0% |
| reconstruct | 1000 | 1.2 ms | 2.3 ms | 3.6 ms | 53.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.6 ms | 1.1 ms | 3.0 ms | 24.9% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.2 ms | 19.0% |
| **pipeline** | 1000 | 2.4 ms | 4.4 ms | 6.0 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 2.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.1% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 3.8 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.9 ms | 2.4 ms | 24.6% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 18.9% |
| **pipeline** | 500 | 2.4 ms | 4.1 ms | 5.4 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 2.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 2.7 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.0 ms | 1.7% |
| publish | 500 | 0.5 ms | 0.9 ms | 2.2 ms | 23.5% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 18.7% |
| **pipeline** | 500 | 2.3 ms | 3.5 ms | 4.7 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.4 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.8% |
| reconstruct | 500 | 1.3 ms | 2.3 ms | 2.8 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.7 ms | 3.3% |
| publish | 500 | 0.5 ms | 1.0 ms | 2.3 ms | 22.5% |
| store | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 19.1% |
| **pipeline** | 500 | 2.5 ms | 4.3 ms | 5.3 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 5.5 ms — the decomposition accounts for about 46% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.3% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 3.1 ms | 52.7% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.1 ms | 4.6% |
| publish | 500 | 0.5 ms | 1.1 ms | 2.2 ms | 21.7% |
| store | 500 | 0.4 ms | 1.0 ms | 2.3 ms | 19.6% |
| **pipeline** | 500 | 2.5 ms | 4.4 ms | 6.4 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 193.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 191.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.4 ms | 3.2 ms | 56.7% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 2.8% |
| publish | 500 | 0.4 ms | 1.1 ms | 1.8 ms | 20.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 18.5% |
| **pipeline** | 500 | 2.1 ms | 4.2 ms | 5.6 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 320.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 318.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.1% |
| reconstruct | 500 | 1.1 ms | 3.4 ms | 8.3 ms | 55.0% |
| handoff | 500 | 0.0 ms | 0.9 ms | 2.6 ms | 3.2% |
| publish | 500 | 0.4 ms | 1.6 ms | 3.1 ms | 20.8% |
| store | 500 | 0.4 ms | 1.4 ms | 3.0 ms | 19.9% |
| **pipeline** | 500 | 2.1 ms | 7.3 ms | 11.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 425.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 422.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

