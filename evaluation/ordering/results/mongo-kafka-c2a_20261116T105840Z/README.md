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

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T11:00:24Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/38503 | 222 | 222 | 0/278 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/69751 | 126 | 126 | 0/374 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/19306 | 303 | 303 | 0/197 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0291% | 3/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/3160 | 420 | 420 | 0/80 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0570% | 4/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/136 | 483 | 483 | 0/17 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.3344% | 42/12561 | 341 | 341 | 0/159 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/66 | 488 | 488 | 0/12 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.7 ms | 6.1 ms | 8.2 ms | -1.9 ms | 12.6 ms | 2 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 2.6 ms | 4.9 ms | 7.1 ms | -1.9 ms | 13.0 ms | 2 | 0 | 4.3 ms |
| 1 | basyx | 500 | 1.9 ms | 3.6 ms | 5.7 ms | -0.5 ms | 6.9 ms | 1 | 0 | 4.2 ms |
| 1 | adapter | 500 | 2.0 ms | 4.0 ms | 6.3 ms | 0.0 ms | 7.4 ms | 0 | 0 | 4.2 ms |
| 2 | basyx | 278 | 1.4 ms | 3.4 ms | 4.7 ms | -7.8 ms | 31.3 ms | 46 | 222 | 4.7 ms |
| 2 | adapter | 374 | 2.5 ms | 4.7 ms | 7.5 ms | -1.1 ms | 9.3 ms | 2 | 126 | 4.7 ms |
| 5 | basyx | 109 | -1.9 ms | 1.1 ms | 19.2 ms | -26.3 ms | 21.2 ms | 99 | 391 | 7.4 ms |
| 5 | adapter | 197 | 2.8 ms | 8.6 ms | 13.6 ms | -21.4 ms | 19.2 ms | 5 | 303 | 7.4 ms |
| 10 | basyx | 144 | -5.8 ms | 33.5 ms | 43.8 ms | -16.7 ms | 43.9 ms | 129 | 356 | 11.8 ms |
| 10 | adapter | 80 | 5.1 ms | 22.7 ms | 37.3 ms | -3.4 ms | 37.3 ms | 4 | 420 | 11.8 ms |
| 20 | basyx | 119 | -11.6 ms | 0.5 ms | 38.7 ms | -26.2 ms | 38.8 ms | 112 | 381 | 15.5 ms |
| 20 | adapter | 17 | 27.7 ms | 150.4 ms | 150.4 ms | 0.5 ms | 150.4 ms | 0 | 483 | 15.5 ms |
| 50 | basyx | 159 | -15.6 ms | 47.8 ms | 49.6 ms | -27.9 ms | 49.9 ms | 133 | 341 | 21.6 ms |
| 50 | adapter | 12 | 15.4 ms | 124.0 ms | 124.0 ms | -4.2 ms | 124.0 ms | 1 | 488 | 21.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 1000 | 1.1 ms | 2.0 ms | 2.9 ms | 41.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.9 ms | 1.6 ms | 3.6 ms | 34.1% |
| store | 1000 | 0.6 ms | 1.2 ms | 2.8 ms | 23.2% |
| **pipeline** | 1000 | 2.8 ms | 4.7 ms | 6.4 ms | 100% |

Pipeline p50 2.8 ms of end-to-end p50 2.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 1.0 ms | 1.8 ms | 2.6 ms | 48.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 1.1 ms | 2.9 ms | 29.4% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 20.5% |
| **pipeline** | 500 | 2.2 ms | 3.6 ms | 5.3 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 3.0 ms | 45.9% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.3 ms | 4.5% |
| publish | 500 | 0.7 ms | 1.2 ms | 2.8 ms | 26.5% |
| store | 500 | 0.6 ms | 0.9 ms | 1.5 ms | 21.4% |
| **pipeline** | 500 | 2.7 ms | 4.3 ms | 7.1 ms | 100% |

Pipeline p50 2.7 ms of end-to-end p50 2.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.7% |
| reconstruct | 500 | 1.3 ms | 2.5 ms | 3.9 ms | 48.6% |
| handoff | 500 | 0.0 ms | 0.8 ms | 2.5 ms | 5.0% |
| publish | 500 | 0.6 ms | 1.3 ms | 2.2 ms | 23.8% |
| store | 500 | 0.5 ms | 1.1 ms | 3.2 ms | 20.9% |
| **pipeline** | 500 | 2.9 ms | 4.9 ms | 6.9 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 2.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.5% |
| reconstruct | 500 | 1.6 ms | 3.5 ms | 5.0 ms | 51.4% |
| handoff | 500 | 0.0 ms | 1.2 ms | 3.7 ms | 5.0% |
| publish | 500 | 0.7 ms | 1.7 ms | 4.5 ms | 22.5% |
| store | 500 | 0.6 ms | 1.5 ms | 3.4 ms | 19.7% |
| **pipeline** | 500 | 3.2 ms | 7.0 ms | 9.7 ms | 100% |

Pipeline p50 3.2 ms of end-to-end p50 5.1 ms — the decomposition accounts for about 63% of the measured latency; the remaining 1.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.1 ms | 2.6 ms | 3.8 ms | 53.4% |
| handoff | 500 | 0.0 ms | 0.9 ms | 2.1 ms | 4.1% |
| publish | 500 | 0.5 ms | 1.5 ms | 2.6 ms | 21.8% |
| store | 500 | 0.4 ms | 1.0 ms | 2.2 ms | 19.5% |
| **pipeline** | 500 | 2.3 ms | 5.0 ms | 7.1 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 27.7 ms — the decomposition accounts for about 8% of the measured latency; the remaining 25.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 4.1 ms | 55.0% |
| handoff | 500 | 0.0 ms | 0.8 ms | 2.1 ms | 3.2% |
| publish | 500 | 0.4 ms | 1.3 ms | 2.7 ms | 21.4% |
| store | 500 | 0.4 ms | 1.1 ms | 2.6 ms | 19.4% |
| **pipeline** | 500 | 1.9 ms | 5.2 ms | 9.0 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 15.4 ms — the decomposition accounts for about 12% of the measured latency; the remaining 13.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T11:02:52Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/38781 | 221 | 221 | 0/279 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/72390 | 119 | 119 | 0/381 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7626 | 376 | 376 | 0/124 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/15931 | 321 | 321 | 0/179 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11935 | 345 | 345 | 0/155 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/171 | 481 | 481 | 0/19 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0275% | 2/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0898% | 11/12246 | 343 | 343 | 0/157 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/105 | 485 | 485 | 0/15 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.4 ms | 3.3 ms | 5.8 ms | -3.9 ms | 8.3 ms | 9 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 2.0 ms | 4.5 ms | 7.1 ms | -1.1 ms | 9.1 ms | 4 | 0 | 4.3 ms |
| 1 | basyx | 500 | 1.1 ms | 2.9 ms | 4.2 ms | -0.5 ms | 9.4 ms | 1 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.6 ms | 3.4 ms | 4.9 ms | 0.0 ms | 6.0 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 279 | 0.5 ms | 2.2 ms | 5.4 ms | -7.3 ms | 7.7 ms | 79 | 221 | 4.9 ms |
| 2 | adapter | 381 | 2.6 ms | 4.9 ms | 7.6 ms | 0.0 ms | 8.7 ms | 0 | 119 | 4.9 ms |
| 5 | basyx | 124 | -2.5 ms | -0.5 ms | 1.0 ms | -7.0 ms | 2.0 ms | 118 | 376 | 7.0 ms |
| 5 | adapter | 179 | 2.7 ms | 6.8 ms | 8.4 ms | -1.0 ms | 9.9 ms | 3 | 321 | 7.0 ms |
| 10 | basyx | 155 | -6.1 ms | -1.0 ms | 6.2 ms | -14.2 ms | 7.2 ms | 152 | 345 | 9.2 ms |
| 10 | adapter | 19 | 9.6 ms | 77.1 ms | 77.1 ms | 0.0 ms | 77.1 ms | 0 | 481 | 9.2 ms |
| 20 | basyx | 121 | -13.6 ms | -7.3 ms | -0.5 ms | -19.2 ms | 15.6 ms | 120 | 379 | 16.0 ms |
| 20 | adapter | 15 | 39.6 ms | 337.6 ms | 337.6 ms | 2.1 ms | 337.6 ms | 0 | 485 | 16.0 ms |
| 50 | basyx | 157 | -51.6 ms | -25.7 ms | -16.5 ms | -83.5 ms | -16.4 ms | 157 | 343 | 55.5 ms |
| 50 | adapter | 15 | 144.8 ms | 404.2 ms | 404.2 ms | -5.2 ms | 404.2 ms | 2 | 485 | 55.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 1.0 ms | 1.9 ms | 3.6 ms | 53.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 0.9 ms | 2.5 ms | 25.3% |
| store | 1000 | 0.4 ms | 0.6 ms | 1.5 ms | 18.9% |
| **pipeline** | 1000 | 2.1 ms | 3.4 ms | 5.3 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.3 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.6 ms | 24.5% |
| store | 500 | 0.3 ms | 0.5 ms | 1.1 ms | 18.4% |
| **pipeline** | 500 | 1.9 ms | 3.0 ms | 4.3 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.9% |
| reconstruct | 500 | 1.3 ms | 2.3 ms | 2.7 ms | 51.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.9 ms | 2.5% |
| publish | 500 | 0.6 ms | 1.1 ms | 1.7 ms | 24.4% |
| store | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 19.8% |
| **pipeline** | 500 | 2.6 ms | 4.1 ms | 6.4 ms | 100% |

Pipeline p50 2.6 ms of end-to-end p50 2.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.6% |
| reconstruct | 500 | 1.2 ms | 2.1 ms | 2.8 ms | 51.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 2.0 ms | 3.9% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.9 ms | 22.7% |
| store | 500 | 0.4 ms | 1.0 ms | 2.5 ms | 20.1% |
| **pipeline** | 500 | 2.5 ms | 4.1 ms | 5.5 ms | 100% |

Pipeline p50 2.5 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 3.1 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.6 ms | 4.6% |
| publish | 500 | 0.5 ms | 1.2 ms | 2.4 ms | 22.3% |
| store | 500 | 0.4 ms | 0.9 ms | 1.5 ms | 19.4% |
| **pipeline** | 500 | 2.4 ms | 4.4 ms | 5.9 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 9.6 ms — the decomposition accounts for about 25% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.2 ms | 3.4 ms | 55.8% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.5 ms | 3.1% |
| publish | 500 | 0.4 ms | 1.0 ms | 2.4 ms | 21.1% |
| store | 500 | 0.4 ms | 0.9 ms | 1.4 ms | 18.9% |
| **pipeline** | 500 | 2.0 ms | 4.2 ms | 6.2 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 39.6 ms — the decomposition accounts for about 5% of the measured latency; the remaining 37.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.2 ms | 3.4 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.0 ms | 2.9% |
| publish | 500 | 0.3 ms | 1.3 ms | 2.6 ms | 21.6% |
| store | 500 | 0.3 ms | 0.8 ms | 1.6 ms | 18.7% |
| **pipeline** | 500 | 1.7 ms | 4.7 ms | 7.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 144.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 143.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T11:05:15Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/40755 | 214 | 214 | 0/286 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/89253 | 77 | 77 | 0/423 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/15400 | 324 | 324 | 0/176 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0117% | 1/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/210 | 479 | 479 | 0/21 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0285% | 2/7021 | 381 | 381 | 0/119 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/45 | 490 | 490 | 0/10 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2234% | 23/10296 | 356 | 356 | 0/144 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/28 | 492 | 492 | 0/8 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 2.7 ms | 4.3 ms | -4.1 ms | 7.2 ms | 8 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.7 ms | 4.7 ms | -0.5 ms | 9.9 ms | 2 | 0 | 4.1 ms |
| 1 | basyx | 500 | 1.2 ms | 3.1 ms | 5.0 ms | -1.6 ms | 6.1 ms | 1 | 0 | 4.4 ms |
| 1 | adapter | 500 | 1.9 ms | 4.2 ms | 5.5 ms | 0.0 ms | 6.7 ms | 0 | 0 | 4.4 ms |
| 2 | basyx | 286 | -0.7 ms | 1.1 ms | 1.6 ms | -10.7 ms | 2.2 ms | 172 | 214 | 4.4 ms |
| 2 | adapter | 423 | 1.8 ms | 3.8 ms | 4.9 ms | -3.2 ms | 6.1 ms | 8 | 77 | 4.4 ms |
| 5 | basyx | 112 | -2.5 ms | -1.1 ms | 0.5 ms | -8.9 ms | 1.4 ms | 110 | 388 | 6.6 ms |
| 5 | adapter | 176 | 2.5 ms | 6.0 ms | 8.1 ms | -1.0 ms | 9.0 ms | 2 | 324 | 6.6 ms |
| 10 | basyx | 131 | -29.1 ms | -11.2 ms | -7.2 ms | -156.7 ms | -5.7 ms | 131 | 369 | 40.0 ms |
| 10 | adapter | 21 | 7.2 ms | 267.5 ms | 283.3 ms | -94.1 ms | 283.3 ms | 5 | 479 | 40.0 ms |
| 20 | basyx | 119 | -44.8 ms | -14.4 ms | 1.6 ms | -84.4 ms | 2.9 ms | 117 | 381 | 52.0 ms |
| 20 | adapter | 10 | 9.4 ms | 360.1 ms | 360.1 ms | -20.0 ms | 360.1 ms | 3 | 490 | 52.0 ms |
| 50 | basyx | 144 | -77.4 ms | -31.5 ms | -19.2 ms | -126.5 ms | -17.1 ms | 144 | 356 | 86.4 ms |
| 50 | adapter | 8 | -4.2 ms | 160.1 ms | 160.1 ms | -73.2 ms | 160.1 ms | 4 | 492 | 86.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 0.9 ms | 1.7 ms | 2.9 ms | 56.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 2.0 ms | 24.1% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.9 ms | 17.8% |
| **pipeline** | 1000 | 1.8 ms | 3.0 ms | 4.4 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.2% |
| reconstruct | 500 | 1.1 ms | 2.0 ms | 3.0 ms | 54.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.9 ms | 24.9% |
| store | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 18.4% |
| **pipeline** | 500 | 2.1 ms | 3.6 ms | 4.7 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 3.9 ms | 55.1% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.9 ms | 1.3% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.9 ms | 23.3% |
| store | 500 | 0.3 ms | 0.6 ms | 1.0 ms | 18.4% |
| **pipeline** | 500 | 2.0 ms | 3.7 ms | 5.1 ms | 100% |

Pipeline p50 2.0 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 3.1 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.4 ms | 2.9% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 22.2% |
| store | 500 | 0.4 ms | 0.8 ms | 2.2 ms | 19.7% |
| **pipeline** | 500 | 2.3 ms | 3.9 ms | 5.1 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.5 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.8 ms | 1.4% |
| reconstruct | 500 | 1.9 ms | 9.6 ms | 13.0 ms | 48.5% |
| handoff | 500 | 0.0 ms | 5.2 ms | 9.4 ms | 9.9% |
| publish | 500 | 0.9 ms | 5.0 ms | 9.1 ms | 22.2% |
| store | 500 | 0.7 ms | 4.0 ms | 7.3 ms | 18.1% |
| **pipeline** | 500 | 6.0 ms | 15.4 ms | 21.1 ms | 100% |

Pipeline p50 6.0 ms of end-to-end p50 7.2 ms — the decomposition accounts for about 84% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.2% |
| reconstruct | 500 | 1.7 ms | 4.6 ms | 9.1 ms | 50.0% |
| handoff | 500 | 0.0 ms | 2.7 ms | 4.8 ms | 6.5% |
| publish | 500 | 0.7 ms | 2.9 ms | 5.8 ms | 22.3% |
| store | 500 | 0.6 ms | 2.6 ms | 4.1 ms | 20.1% |
| **pipeline** | 500 | 3.4 ms | 10.5 ms | 12.6 ms | 100% |

Pipeline p50 3.4 ms of end-to-end p50 9.4 ms — the decomposition accounts for about 36% of the measured latency; the remaining 6.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 3.2 ms | 55.9% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.3 ms | 3.0% |
| publish | 500 | 0.3 ms | 1.1 ms | 2.6 ms | 21.2% |
| store | 500 | 0.3 ms | 0.9 ms | 1.5 ms | 18.8% |
| **pipeline** | 500 | 1.7 ms | 4.9 ms | 7.2 ms | 100% |

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T11:07:39Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/39621 | 218 | 218 | 0/282 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/81810 | 95 | 95 | 0/405 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0119% | 1/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/210 | 479 | 479 | 0/21 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0549% | 3/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/36 | 491 | 491 | 0/9 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0952% | 9/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.4 ms | 3.0 ms | 5.4 ms | -2.6 ms | 8.2 ms | 7 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 2.1 ms | 4.5 ms | 6.6 ms | -1.3 ms | 8.7 ms | 3 | 0 | 4.5 ms |
| 1 | basyx | 500 | 1.2 ms | 5.0 ms | 6.5 ms | -2.1 ms | 8.3 ms | 3 | 0 | 3.9 ms |
| 1 | adapter | 500 | 1.9 ms | 5.8 ms | 7.5 ms | -1.1 ms | 9.5 ms | 1 | 0 | 3.9 ms |
| 2 | basyx | 282 | 0.0 ms | 1.5 ms | 2.1 ms | -6.7 ms | 3.6 ms | 124 | 218 | 4.5 ms |
| 2 | adapter | 405 | 2.1 ms | 3.6 ms | 4.5 ms | 0.0 ms | 7.1 ms | 0 | 95 | 4.5 ms |
| 5 | basyx | 131 | -2.7 ms | 0.0 ms | 2.0 ms | -10.5 ms | 4.0 ms | 124 | 369 | 7.7 ms |
| 5 | adapter | 143 | 3.8 ms | 9.8 ms | 12.1 ms | -2.3 ms | 14.8 ms | 4 | 357 | 7.7 ms |
| 10 | basyx | 130 | -6.5 ms | -2.3 ms | 0.9 ms | -19.1 ms | 1.0 ms | 128 | 370 | 9.4 ms |
| 10 | adapter | 21 | 6.3 ms | 119.1 ms | 161.1 ms | 0.5 ms | 161.1 ms | 0 | 479 | 9.4 ms |
| 20 | basyx | 105 | -12.4 ms | -6.5 ms | -4.9 ms | -18.4 ms | 0.0 ms | 104 | 395 | 16.1 ms |
| 20 | adapter | 9 | 15.9 ms | 197.1 ms | 197.1 ms | -5.3 ms | 197.1 ms | 1 | 491 | 16.1 ms |
| 50 | basyx | 138 | -125.9 ms | -37.5 ms | -20.6 ms | -163.8 ms | -15.3 ms | 138 | 362 | 126.3 ms |
| 50 | adapter | 14 | 98.4 ms | 418.6 ms | 418.6 ms | -16.9 ms | 418.6 ms | 4 | 486 | 126.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 1000 | 1.1 ms | 2.2 ms | 3.1 ms | 52.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.6 ms | 0.9 ms | 1.8 ms | 25.2% |
| store | 1000 | 0.4 ms | 0.7 ms | 1.9 ms | 19.6% |
| **pipeline** | 1000 | 2.3 ms | 3.8 ms | 4.7 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 1.0 ms | 1.7 ms | 2.3 ms | 55.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 24.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 18.2% |
| **pipeline** | 500 | 1.9 ms | 2.9 ms | 4.0 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 2.4 ms | 53.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 1.3% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 23.8% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 19.2% |
| **pipeline** | 500 | 2.2 ms | 3.4 ms | 4.2 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 2.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.2 ms | 0.3 ms | 1.7% |
| reconstruct | 500 | 1.4 ms | 2.9 ms | 3.8 ms | 50.4% |
| handoff | 500 | 0.0 ms | 0.7 ms | 2.0 ms | 4.9% |
| publish | 500 | 0.6 ms | 1.4 ms | 3.2 ms | 23.5% |
| store | 500 | 0.5 ms | 1.1 ms | 1.6 ms | 19.5% |
| **pipeline** | 500 | 2.9 ms | 4.9 ms | 7.1 ms | 100% |

Pipeline p50 2.9 ms of end-to-end p50 3.8 ms — the decomposition accounts for about 77% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 3.1 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.3 ms | 3.8% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.8 ms | 22.4% |
| store | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 18.9% |
| **pipeline** | 500 | 2.3 ms | 4.0 ms | 5.3 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 6.3 ms — the decomposition accounts for about 36% of the measured latency; the remaining 4.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 1.9 ms | 2.5 ms | 56.4% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.2 ms | 2.8% |
| publish | 500 | 0.4 ms | 0.9 ms | 2.0 ms | 21.1% |
| store | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 18.6% |
| **pipeline** | 500 | 1.8 ms | 3.9 ms | 5.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 15.9 ms — the decomposition accounts for about 11% of the measured latency; the remaining 14.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 3.5 ms | 53.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 3.0% |
| publish | 500 | 0.4 ms | 1.0 ms | 1.7 ms | 21.7% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 20.4% |
| **pipeline** | 500 | 2.1 ms | 4.3 ms | 6.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 98.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 96.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2a (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T11:10:03Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/40755 | 214 | 214 | 0/286 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/88831 | 78 | 78 | 0/422 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8001 | 373 | 373 | 0/127 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/10878 | 352 | 352 | 0/148 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0109% | 1/9180 | 364 | 364 | 0/136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/190 | 480 | 480 | 0/20 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0400% | 3/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/91 | 486 | 486 | 0/14 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1798% | 17/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/136 | 483 | 483 | 0/17 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 2.3 ms | 4.3 ms | -3.2 ms | 6.2 ms | 11 | 0 | 4.1 ms |
| 1 | adapter | 1000 | 1.7 ms | 3.7 ms | 5.7 ms | -2.3 ms | 6.9 ms | 8 | 0 | 4.1 ms |
| 1 | basyx | 500 | 1.4 ms | 2.9 ms | 4.5 ms | -1.2 ms | 6.7 ms | 4 | 0 | 4.4 ms |
| 1 | adapter | 500 | 2.1 ms | 4.0 ms | 5.2 ms | -0.5 ms | 7.8 ms | 3 | 0 | 4.4 ms |
| 2 | basyx | 286 | -0.5 ms | 1.8 ms | 3.2 ms | -11.4 ms | 6.7 ms | 146 | 214 | 5.3 ms |
| 2 | adapter | 422 | 2.5 ms | 4.7 ms | 6.8 ms | -1.6 ms | 8.6 ms | 3 | 78 | 5.3 ms |
| 5 | basyx | 127 | -2.9 ms | -1.1 ms | 1.0 ms | -10.0 ms | 1.0 ms | 123 | 373 | 7.2 ms |
| 5 | adapter | 148 | 3.1 ms | 7.1 ms | 8.5 ms | -0.5 ms | 12.5 ms | 2 | 352 | 7.2 ms |
| 10 | basyx | 136 | -6.8 ms | -3.2 ms | -0.5 ms | -14.2 ms | 1.2 ms | 135 | 364 | 9.9 ms |
| 10 | adapter | 20 | 6.8 ms | 76.8 ms | 137.8 ms | -0.7 ms | 137.8 ms | 1 | 480 | 9.9 ms |
| 20 | basyx | 123 | -26.2 ms | -10.2 ms | -2.1 ms | -36.0 ms | 1.5 ms | 122 | 377 | 28.8 ms |
| 20 | adapter | 14 | 93.1 ms | 336.2 ms | 336.2 ms | -8.4 ms | 336.2 ms | 2 | 486 | 28.8 ms |
| 50 | basyx | 138 | -103.3 ms | -39.9 ms | -28.0 ms | -151.5 ms | -24.2 ms | 138 | 362 | 105.2 ms |
| 50 | adapter | 17 | 285.3 ms | 416.9 ms | 416.9 ms | -8.7 ms | 416.9 ms | 1 | 483 | 105.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 1000 | 1.0 ms | 1.9 ms | 2.8 ms | 55.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.7 ms | 24.0% |
| store | 1000 | 0.3 ms | 0.6 ms | 1.0 ms | 18.1% |
| **pipeline** | 1000 | 1.9 ms | 3.2 ms | 4.5 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.0% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 2.5 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.5 ms | 1.0 ms | 2.6 ms | 25.3% |
| store | 500 | 0.4 ms | 0.6 ms | 1.2 ms | 19.0% |
| **pipeline** | 500 | 2.3 ms | 3.6 ms | 5.3 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.9% |
| reconstruct | 500 | 1.3 ms | 2.4 ms | 2.9 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 1.7% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.8 ms | 24.5% |
| store | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 19.5% |
| **pipeline** | 500 | 2.6 ms | 4.1 ms | 5.8 ms | 100% |

Pipeline p50 2.6 ms of end-to-end p50 2.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.5% |
| reconstruct | 500 | 1.2 ms | 2.5 ms | 3.9 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.2 ms | 3.6% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.7 ms | 22.6% |
| store | 500 | 0.5 ms | 0.9 ms | 1.7 ms | 19.4% |
| **pipeline** | 500 | 2.6 ms | 4.2 ms | 6.1 ms | 100% |

Pipeline p50 2.6 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 82% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.2 ms | 2.3 ms | 3.0 ms | 53.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 3.4% |
| publish | 500 | 0.5 ms | 1.1 ms | 1.8 ms | 22.3% |
| store | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 19.9% |
| **pipeline** | 500 | 2.4 ms | 3.9 ms | 5.3 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 6.8 ms — the decomposition accounts for about 35% of the measured latency; the remaining 4.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.6 ms | 3.9 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.3 ms | 2.7% |
| publish | 500 | 0.4 ms | 1.2 ms | 1.9 ms | 21.4% |
| store | 500 | 0.4 ms | 1.1 ms | 1.7 ms | 19.8% |
| **pipeline** | 500 | 2.1 ms | 4.8 ms | 7.8 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 93.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 91.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 1.1 ms | 2.3 ms | 4.2 ms | 53.8% |
| handoff | 500 | 0.0 ms | 0.7 ms | 1.2 ms | 3.3% |
| publish | 500 | 0.5 ms | 1.0 ms | 1.7 ms | 21.8% |
| store | 500 | 0.4 ms | 0.9 ms | 1.6 ms | 19.7% |
| **pipeline** | 500 | 2.3 ms | 4.5 ms | 7.4 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 285.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 283.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

