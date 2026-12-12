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

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:43:27Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0100% | 1/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0250% | 1/4005 | 410 | 410 | 0/90 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1253% | 14/11175 | 350 | 350 | 0/150 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 7.1 ms | 11.2 ms | 14.1 ms | 0.0 ms | 19.0 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 1.9 ms | 5.5 ms | 8.3 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.9 ms |
| 1 | basyx | 500 | 6.2 ms | 11.1 ms | 12.7 ms | 1.5 ms | 14.2 ms | 0 | 0 | 3.1 ms |
| 1 | adapter | 500 | 1.9 ms | 7.1 ms | 8.4 ms | 0.5 ms | 10.2 ms | 0 | 0 | 3.1 ms |
| 2 | basyx | 252 | 6.2 ms | 6.7 ms | 11.4 ms | 1.5 ms | 12.5 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 500 | 2.1 ms | 3.8 ms | 7.8 ms | 0.5 ms | 9.1 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 109 | 3.6 ms | 5.9 ms | 8.2 ms | -15.6 ms | 45.2 ms | 7 | 391 | 6.0 ms |
| 5 | adapter | 500 | 3.0 ms | 5.6 ms | 7.6 ms | -15.7 ms | 45.6 ms | 19 | 0 | 6.0 ms |
| 10 | basyx | 142 | 0.5 ms | 6.7 ms | 24.5 ms | -6.7 ms | 26.5 ms | 62 | 358 | 7.2 ms |
| 10 | adapter | 500 | 12.1 ms | 102.8 ms | 105.8 ms | 1.0 ms | 108.2 ms | 0 | 0 | 7.2 ms |
| 20 | basyx | 90 | -4.8 ms | 1.6 ms | 6.8 ms | -23.8 ms | 6.8 ms | 75 | 410 | 12.1 ms |
| 20 | adapter | 500 | 38.6 ms | 129.5 ms | 132.4 ms | 1.6 ms | 133.1 ms | 0 | 0 | 12.1 ms |
| 50 | basyx | 150 | -16.3 ms | 29.9 ms | 48.0 ms | -26.5 ms | 50.1 ms | 136 | 350 | 21.8 ms |
| 50 | adapter | 500 | 160.7 ms | 202.1 ms | 209.9 ms | 2.1 ms | 212.1 ms | 0 | 0 | 21.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.8 ms | 39.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.3 ms | 1.7 ms | 36.5% |
| store | 1000 | 0.5 ms | 0.8 ms | 1.2 ms | 23.0% |
| **pipeline** | 1000 | 2.1 ms | 3.3 ms | 4.0 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.8 ms | 44.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.8 ms | 0.8 ms | 32.6% |
| store | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 21.4% |
| **pipeline** | 500 | 1.9 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 43.9% |
| handoff | 500 | 0.0 ms | 0.6 ms | 0.8 ms | 8.4% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 26.8% |
| store | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 19.5% |
| **pipeline** | 500 | 1.9 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.1 ms | 46.1% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.9 ms | 6.9% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 24.2% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 21.5% |
| **pipeline** | 500 | 1.9 ms | 3.0 ms | 3.4 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 64% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.6 ms | 47.2% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.2 ms | 6.8% |
| publish | 500 | 0.5 ms | 0.9 ms | 1.3 ms | 23.5% |
| store | 500 | 0.4 ms | 0.8 ms | 1.1 ms | 21.2% |
| **pipeline** | 500 | 2.2 ms | 3.6 ms | 22.6 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 12.1 ms — the decomposition accounts for about 18% of the measured latency; the remaining 9.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.5 ms | 50.3% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.1 ms | 5.4% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.4 ms | 22.7% |
| store | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 20.4% |
| **pipeline** | 500 | 1.9 ms | 3.5 ms | 4.1 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 38.6 ms — the decomposition accounts for about 5% of the measured latency; the remaining 36.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.5 ms | 55.5% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.2 ms | 3.2% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.4 ms | 21.6% |
| store | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 18.6% |
| **pipeline** | 500 | 1.3 ms | 3.5 ms | 4.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 160.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 159.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:45:58Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6441 | 386 | 386 | 0/114 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0295% | 2/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0396% | 2/5050 | 399 | 399 | 0/101 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2539% | 24/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.2 ms | 9.5 ms | 11.5 ms | 1.5 ms | 16.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.5 ms | 5.4 ms | 7.2 ms | 0.0 ms | 11.8 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 6.8 ms | 11.0 ms | 1.6 ms | 11.6 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.4 ms | 2.7 ms | 6.6 ms | 0.0 ms | 7.5 ms | 0 | 0 | 4.0 ms |
| 2 | basyx | 252 | 5.8 ms | 6.2 ms | 8.7 ms | 0.0 ms | 10.5 ms | 0 | 248 | 4.9 ms |
| 2 | adapter | 500 | 1.6 ms | 3.4 ms | 5.2 ms | 0.5 ms | 7.9 ms | 0 | 0 | 4.9 ms |
| 5 | basyx | 114 | 2.9 ms | 4.4 ms | 6.2 ms | -23.3 ms | 9.2 ms | 8 | 386 | 5.7 ms |
| 5 | adapter | 500 | 2.4 ms | 4.4 ms | 6.3 ms | -24.0 ms | 9.7 ms | 26 | 0 | 5.7 ms |
| 10 | basyx | 117 | 0.0 ms | 4.2 ms | 5.5 ms | -5.4 ms | 6.0 ms | 56 | 383 | 7.0 ms |
| 10 | adapter | 500 | 8.5 ms | 79.8 ms | 106.1 ms | 1.1 ms | 114.6 ms | 0 | 0 | 7.0 ms |
| 20 | basyx | 101 | -3.7 ms | 2.0 ms | 5.2 ms | -17.2 ms | 5.5 ms | 82 | 399 | 9.3 ms |
| 20 | adapter | 500 | 125.0 ms | 169.3 ms | 171.5 ms | 2.1 ms | 172.6 ms | 0 | 0 | 9.3 ms |
| 50 | basyx | 138 | -47.0 ms | -11.2 ms | -9.0 ms | -68.0 ms | -8.2 ms | 138 | 362 | 52.2 ms |
| 50 | adapter | 500 | 192.5 ms | 280.0 ms | 292.7 ms | 2.2 ms | 295.4 ms | 0 | 0 | 52.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 50.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.5 ms | 0.7 ms | 0.8 ms | 28.3% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.3% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 26.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 19.3% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 51.3% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 24.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.0% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 52.2% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.5 ms | 4.1% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.0 ms | 23.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.3% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.4 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.5 ms | 50.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 5.0% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 23.3% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.2% |
| **pipeline** | 500 | 1.8 ms | 3.2 ms | 4.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 8.5 ms — the decomposition accounts for about 21% of the measured latency; the remaining 6.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.2 ms | 53.2% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 3.8% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 22.5% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.3% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 4.0 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 125.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 123.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.9 ms | 2.5% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.1 ms | 21.0% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.5% |
| **pipeline** | 500 | 1.2 ms | 3.1 ms | 4.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 192.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 191.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:48:26Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31125 | 250 | 250 | 0/250 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8385 | 370 | 370 | 0/130 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5460 | 395 | 395 | 0/105 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0164% | 1/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0618% | 3/4851 | 401 | 401 | 0/99 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 7.2 ms | 10.7 ms | 1.5 ms | 13.6 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.8 ms | 6.0 ms | 0.0 ms | 8.7 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 6.0 ms | 7.5 ms | 10.7 ms | 1.7 ms | 14.0 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.4 ms | 2.7 ms | 6.6 ms | 0.0 ms | 9.6 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 250 | 5.8 ms | 6.1 ms | 6.3 ms | 1.3 ms | 6.5 ms | 0 | 250 | 4.3 ms |
| 2 | adapter | 500 | 1.6 ms | 3.3 ms | 3.6 ms | 0.5 ms | 5.5 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 130 | 2.9 ms | 4.4 ms | 6.0 ms | -7.1 ms | 6.1 ms | 9 | 370 | 5.5 ms |
| 5 | adapter | 500 | 2.4 ms | 4.4 ms | 5.7 ms | 0.5 ms | 8.5 ms | 0 | 0 | 5.5 ms |
| 10 | basyx | 105 | 0.0 ms | 3.7 ms | 4.9 ms | -5.1 ms | 5.0 ms | 43 | 395 | 6.9 ms |
| 10 | adapter | 500 | 4.4 ms | 7.6 ms | 9.0 ms | 1.0 ms | 9.7 ms | 0 | 0 | 6.9 ms |
| 20 | basyx | 111 | -3.2 ms | 1.5 ms | 4.1 ms | -9.8 ms | 5.8 ms | 89 | 389 | 9.0 ms |
| 20 | adapter | 500 | 135.4 ms | 170.1 ms | 173.1 ms | 1.5 ms | 174.4 ms | 0 | 0 | 9.0 ms |
| 50 | basyx | 99 | -47.4 ms | -13.3 ms | -8.2 ms | -63.1 ms | -8.2 ms | 99 | 401 | 48.5 ms |
| 50 | adapter | 500 | 182.6 ms | 275.6 ms | 291.3 ms | 2.1 ms | 296.0 ms | 0 | 0 | 48.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 53.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 26.0% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.0% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 53.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 25.9% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 51.3% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.9 ms | 24.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 18.6% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 53.0% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 3.4% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.3% |
| **pipeline** | 500 | 1.6 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.4 ms — the decomposition accounts for about 64% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 52.9% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 4.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.0 ms | 22.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.2% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 4.4 ms — the decomposition accounts for about 37% of the measured latency; the remaining 2.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.2 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.3% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 21.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.2% |
| **pipeline** | 500 | 1.5 ms | 2.8 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 135.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 134.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.4 ms | 57.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 2.1% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 20.8% |
| store | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 18.3% |
| **pipeline** | 500 | 1.2 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 182.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 181.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:50:53Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32131 | 246 | 246 | 0/254 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5565 | 394 | 394 | 0/106 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6670 | 384 | 384 | 0/116 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0161% | 1/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0680% | 4/5886 | 391 | 391 | 0/109 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 6.6 ms | 10.5 ms | 1.7 ms | 14.5 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.7 ms | 5.9 ms | 0.0 ms | 10.7 ms | 0 | 0 | 4.0 ms |
| 1 | basyx | 500 | 6.0 ms | 6.4 ms | 9.5 ms | 1.7 ms | 13.7 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.3 ms | 2.7 ms | 4.7 ms | 0.0 ms | 9.1 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 254 | 5.7 ms | 6.1 ms | 8.6 ms | 0.9 ms | 9.5 ms | 0 | 246 | 4.4 ms |
| 2 | adapter | 500 | 1.7 ms | 5.0 ms | 77.8 ms | 0.0 ms | 110.1 ms | 0 | 0 | 4.4 ms |
| 5 | basyx | 106 | 3.1 ms | 3.9 ms | 4.3 ms | -2.3 ms | 5.6 ms | 2 | 394 | 5.5 ms |
| 5 | adapter | 500 | 2.6 ms | 4.3 ms | 5.2 ms | 0.0 ms | 8.3 ms | 0 | 0 | 5.5 ms |
| 10 | basyx | 116 | 0.0 ms | 4.3 ms | 4.7 ms | -4.1 ms | 5.2 ms | 57 | 384 | 6.7 ms |
| 10 | adapter | 500 | 5.0 ms | 7.7 ms | 8.6 ms | 1.0 ms | 11.8 ms | 0 | 0 | 6.7 ms |
| 20 | basyx | 112 | -3.2 ms | 1.3 ms | 3.2 ms | -9.4 ms | 6.1 ms | 86 | 388 | 9.1 ms |
| 20 | adapter | 500 | 140.7 ms | 179.0 ms | 183.0 ms | 2.2 ms | 183.7 ms | 0 | 0 | 9.1 ms |
| 50 | basyx | 109 | -43.5 ms | -11.6 ms | -7.4 ms | -62.6 ms | -7.0 ms | 109 | 391 | 48.3 ms |
| 50 | adapter | 500 | 182.5 ms | 280.0 ms | 298.8 ms | 0.0 ms | 303.9 ms | 0 | 0 | 48.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 0.7 ms | 1.6 ms | 1.9 ms | 53.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.6 ms | 0.7 ms | 25.6% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 19.2% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.9 ms | 53.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 25.3% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.9% |
| **pipeline** | 500 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.8 ms | 51.9% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 4.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 23.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 18.3% |
| **pipeline** | 500 | 1.5 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.0 ms | 53.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.5 ms | 3.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 22.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.5 ms | 19.0% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 59% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.8% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 22.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.7 ms | 19.7% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 3.3 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 5.0 ms — the decomposition accounts for about 33% of the measured latency; the remaining 3.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.3% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 22.1% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.4% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 140.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 139.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.4 ms | 57.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 2.1% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 21.1% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 18.2% |
| **pipeline** | 500 | 1.2 ms | 3.0 ms | 4.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 182.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 181.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T03:53:21Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/31626 | 248 | 248 | 0/252 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/5356 | 396 | 396 | 0/104 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0133% | 1/7503 | 377 | 377 | 0/123 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/3081 | 421 | 421 | 0/79 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0819% | 5/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.0 ms | 6.4 ms | 9.9 ms | 1.3 ms | 12.5 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.7 ms | 5.6 ms | 0.0 ms | 8.4 ms | 0 | 0 | 3.8 ms |
| 1 | basyx | 500 | 5.9 ms | 6.6 ms | 9.5 ms | 1.3 ms | 11.7 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.3 ms | 3.6 ms | 6.2 ms | 0.0 ms | 6.9 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 252 | 5.5 ms | 6.0 ms | 6.6 ms | 0.0 ms | 10.2 ms | 0 | 248 | 4.3 ms |
| 2 | adapter | 500 | 1.5 ms | 3.0 ms | 3.5 ms | 0.0 ms | 6.9 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 104 | 2.7 ms | 3.8 ms | 4.2 ms | -3.4 ms | 7.0 ms | 7 | 396 | 5.6 ms |
| 5 | adapter | 500 | 2.2 ms | 4.1 ms | 4.8 ms | -4.1 ms | 9.5 ms | 16 | 0 | 5.6 ms |
| 10 | basyx | 123 | 0.0 ms | 4.7 ms | 8.4 ms | -6.9 ms | 9.6 ms | 56 | 377 | 6.5 ms |
| 10 | adapter | 500 | 4.5 ms | 7.4 ms | 10.1 ms | 0.0 ms | 11.5 ms | 0 | 0 | 6.5 ms |
| 20 | basyx | 79 | -3.9 ms | 2.5 ms | 5.8 ms | -7.7 ms | 5.8 ms | 63 | 421 | 9.6 ms |
| 20 | adapter | 500 | 136.8 ms | 183.6 ms | 185.3 ms | 1.5 ms | 185.8 ms | 0 | 0 | 9.6 ms |
| 50 | basyx | 111 | -47.8 ms | -21.1 ms | -18.6 ms | -68.7 ms | -18.1 ms | 111 | 389 | 54.6 ms |
| 50 | adapter | 500 | 187.8 ms | 279.5 ms | 288.4 ms | 1.6 ms | 290.0 ms | 0 | 0 | 54.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.7 ms | 1.6 ms | 1.8 ms | 53.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.6 ms | 25.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.9% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.8 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 25.2% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.5% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.9 ms | 53.6% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.4 ms | 2.8% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 23.6% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 18.4% |
| **pipeline** | 500 | 1.5 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.0 ms | 54.6% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.5 ms | 3.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 22.1% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.0% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 2.2 ms — the decomposition accounts for about 66% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 3.2% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.0 ms | 22.5% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.0% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 4.5 ms — the decomposition accounts for about 36% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.1 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.7 ms | 3.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.8% |
| store | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 19.1% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 136.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 135.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.5 ms | 2.4 ms | 57.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 2.3% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.2 ms | 20.9% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.3% |
| **pipeline** | 500 | 1.2 ms | 2.7 ms | 4.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 187.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 186.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

