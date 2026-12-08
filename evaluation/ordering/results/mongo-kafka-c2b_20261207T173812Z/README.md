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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:38:12Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/35511 | 233 | 233 | 0/267 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6105 | 389 | 389 | 0/111 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0300% | 3/10011 | 358 | 358 | 0/142 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0689% | 5/7260 | 379 | 379 | 0/121 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2525% | 35/13861 | 333 | 333 | 0/167 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.1 ms | 5.3 ms | 7.4 ms | -6.8 ms | 10.1 ms | 2 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 2.0 ms | 4.6 ms | 6.3 ms | -0.5 ms | 9.3 ms | 1 | 0 | 3.6 ms |
| 1 | basyx | 500 | 1.6 ms | 4.1 ms | 6.5 ms | 0.0 ms | 6.9 ms | 0 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.7 ms | 4.3 ms | 6.6 ms | 0.0 ms | 7.5 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 267 | 1.1 ms | 2.6 ms | 4.9 ms | -4.8 ms | 11.6 ms | 33 | 233 | 4.5 ms |
| 2 | adapter | 500 | 2.2 ms | 4.8 ms | 8.2 ms | 0.0 ms | 23.9 ms | 0 | 0 | 4.5 ms |
| 5 | basyx | 111 | -1.9 ms | -0.5 ms | 3.2 ms | -7.4 ms | 6.8 ms | 106 | 389 | 7.1 ms |
| 5 | adapter | 500 | 3.7 ms | 7.3 ms | 12.5 ms | 0.0 ms | 18.3 ms | 0 | 0 | 7.1 ms |
| 10 | basyx | 142 | -5.9 ms | -1.6 ms | 34.6 ms | -13.0 ms | 35.3 ms | 137 | 358 | 9.4 ms |
| 10 | adapter | 500 | 18.7 ms | 29.6 ms | 31.7 ms | 1.3 ms | 35.4 ms | 0 | 0 | 9.4 ms |
| 20 | basyx | 121 | -11.5 ms | 32.2 ms | 60.2 ms | -20.3 ms | 60.2 ms | 106 | 379 | 15.4 ms |
| 20 | adapter | 500 | 111.0 ms | 157.7 ms | 176.3 ms | 1.5 ms | 182.4 ms | 0 | 0 | 15.4 ms |
| 50 | basyx | 167 | -19.2 ms | 33.8 ms | 47.7 ms | -29.6 ms | 48.2 ms | 154 | 333 | 24.0 ms |
| 50 | adapter | 500 | 62.9 ms | 104.1 ms | 108.3 ms | 2.0 ms | 112.2 ms | 0 | 0 | 24.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 39.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.8 ms | 1.4 ms | 1.8 ms | 36.2% |
| store | 1000 | 0.5 ms | 1.0 ms | 1.4 ms | 22.9% |
| **pipeline** | 1000 | 2.1 ms | 3.5 ms | 4.2 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 2.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 44.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.6 ms | 0.9 ms | 1.1 ms | 31.5% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 21.8% |
| **pipeline** | 500 | 1.9 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.7 ms | 42.1% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.2 ms | 6.1% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.6 ms | 28.1% |
| store | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 22.3% |
| **pipeline** | 500 | 2.3 ms | 3.8 ms | 5.2 ms | 100% |

Pipeline p50 2.3 ms of end-to-end p50 2.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.7 ms | 46.1% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.4 ms | 6.8% |
| publish | 500 | 0.6 ms | 1.0 ms | 1.5 ms | 24.5% |
| store | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 21.1% |
| **pipeline** | 500 | 2.4 ms | 3.9 ms | 4.9 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 3.7 ms — the decomposition accounts for about 65% of the measured latency; the remaining 1.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.1 ms | 2.4 ms | 3.5 ms | 49.9% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.4 ms | 5.6% |
| publish | 500 | 0.5 ms | 1.2 ms | 1.9 ms | 23.5% |
| store | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 19.6% |
| **pipeline** | 500 | 2.4 ms | 4.4 ms | 5.5 ms | 100% |

Pipeline p50 2.4 ms of end-to-end p50 18.7 ms — the decomposition accounts for about 13% of the measured latency; the remaining 16.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 3.0 ms | 51.9% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.7 ms | 4.6% |
| publish | 500 | 0.4 ms | 1.0 ms | 2.1 ms | 22.4% |
| store | 500 | 0.4 ms | 0.9 ms | 1.8 ms | 19.8% |
| **pipeline** | 500 | 2.1 ms | 4.5 ms | 6.4 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 111.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 108.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 2.1 ms | 3.5 ms | 54.2% |
| handoff | 500 | 0.0 ms | 0.8 ms | 1.9 ms | 3.9% |
| publish | 500 | 0.3 ms | 1.3 ms | 2.3 ms | 22.2% |
| store | 500 | 0.3 ms | 0.9 ms | 1.6 ms | 18.6% |
| **pipeline** | 500 | 1.5 ms | 4.8 ms | 6.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 62.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 61.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:40:37Z.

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
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/7750 | 375 | 375 | 0/125 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/11935 | 345 | 345 | 0/155 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0610% | 4/6555 | 385 | 385 | 0/115 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1970% | 20/10153 | 357 | 357 | 0/143 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.2 ms | 4.0 ms | 5.8 ms | -2.6 ms | 8.8 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.5 ms | 4.5 ms | 6.4 ms | -2.6 ms | 8.8 ms | 2 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.1 ms | 3.4 ms | 5.1 ms | 0.0 ms | 7.4 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.3 ms | 4.3 ms | 5.7 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 279 | -0.6 ms | 1.3 ms | 2.2 ms | -5.7 ms | 5.5 ms | 155 | 221 | 4.3 ms |
| 2 | adapter | 500 | 1.6 ms | 3.3 ms | 4.8 ms | 0.0 ms | 7.5 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 125 | -2.6 ms | -1.1 ms | 0.6 ms | -10.0 ms | 0.8 ms | 121 | 375 | 6.6 ms |
| 5 | adapter | 500 | 2.8 ms | 4.9 ms | 5.4 ms | -4.6 ms | 6.2 ms | 6 | 0 | 6.6 ms |
| 10 | basyx | 155 | -6.0 ms | -2.7 ms | 2.6 ms | -11.1 ms | 11.5 ms | 152 | 345 | 9.0 ms |
| 10 | adapter | 500 | 120.1 ms | 210.6 ms | 231.9 ms | 0.5 ms | 253.8 ms | 0 | 0 | 9.0 ms |
| 20 | basyx | 115 | -11.8 ms | -6.6 ms | -4.9 ms | -17.1 ms | -1.0 ms | 115 | 385 | 13.7 ms |
| 20 | adapter | 500 | 218.9 ms | 280.3 ms | 286.5 ms | 1.6 ms | 287.6 ms | 0 | 0 | 13.7 ms |
| 50 | basyx | 143 | -34.4 ms | -2.9 ms | 3.2 ms | -54.8 ms | 3.7 ms | 138 | 357 | 33.7 ms |
| 50 | adapter | 500 | 221.9 ms | 271.9 ms | 281.6 ms | 4.4 ms | 284.3 ms | 0 | 0 | 33.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 2.0 ms | 50.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.7 ms | 1.0 ms | 26.9% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 20.1% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.4 ms | 0.6 ms | 0.7 ms | 26.0% |
| store | 500 | 0.3 ms | 0.5 ms | 0.6 ms | 19.5% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.1 ms | 51.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.4 ms | 1.6% |
| publish | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 25.4% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.8% |
| **pipeline** | 500 | 1.7 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 49.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.7 ms | 4.7% |
| publish | 500 | 0.5 ms | 0.8 ms | 1.0 ms | 24.0% |
| store | 500 | 0.4 ms | 0.6 ms | 0.8 ms | 20.2% |
| **pipeline** | 500 | 1.9 ms | 3.1 ms | 3.6 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 68% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.8 ms | 51.3% |
| handoff | 500 | 0.0 ms | 0.7 ms | 0.9 ms | 5.1% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.2 ms | 22.6% |
| store | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 19.8% |
| **pipeline** | 500 | 2.1 ms | 3.5 ms | 4.3 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 120.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 118.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 54.8% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 3.0% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.5 ms | 22.0% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.0% |
| **pipeline** | 500 | 1.6 ms | 3.2 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 218.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 217.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.8 ms | 57.1% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.1 ms | 2.4% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.3 ms | 21.5% |
| store | 500 | 0.2 ms | 0.6 ms | 1.2 ms | 17.8% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 4.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 221.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 220.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:42:57Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/46665 | 194 | 194 | 0/306 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/9730 | 360 | 360 | 0/140 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0106% | 1/9453 | 362 | 362 | 0/138 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0977% | 4/4095 | 409 | 409 | 0/91 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0579% | 4/6903 | 382 | 382 | 0/118 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.2 ms | 3.0 ms | -1.4 ms | 4.7 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.6 ms | 4.4 ms | -1.4 ms | 13.6 ms | 1 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.4 ms | 4.7 ms | -1.5 ms | 13.6 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.1 ms | 3.3 ms | 5.4 ms | -1.5 ms | 14.2 ms | 1 | 0 | 3.7 ms |
| 2 | basyx | 306 | -1.1 ms | 0.5 ms | 1.1 ms | -14.1 ms | 2.8 ms | 225 | 194 | 4.2 ms |
| 2 | adapter | 500 | 1.2 ms | 3.1 ms | 4.2 ms | 0.0 ms | 15.0 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 140 | -2.6 ms | -1.0 ms | -0.5 ms | -6.9 ms | 0.5 ms | 139 | 360 | 6.0 ms |
| 5 | adapter | 500 | 3.0 ms | 5.5 ms | 6.6 ms | -1.0 ms | 7.3 ms | 2 | 0 | 6.0 ms |
| 10 | basyx | 138 | -5.5 ms | -3.1 ms | -1.6 ms | -11.4 ms | -0.5 ms | 138 | 362 | 7.7 ms |
| 10 | adapter | 500 | 94.3 ms | 136.3 ms | 137.6 ms | 1.0 ms | 138.6 ms | 0 | 0 | 7.7 ms |
| 20 | basyx | 91 | -12.3 ms | -5.6 ms | 0.5 ms | -16.3 ms | 0.5 ms | 90 | 409 | 14.5 ms |
| 20 | adapter | 500 | 198.3 ms | 259.2 ms | 262.1 ms | 3.3 ms | 262.7 ms | 0 | 0 | 14.5 ms |
| 50 | basyx | 118 | -76.9 ms | -39.4 ms | -25.5 ms | -99.8 ms | -24.6 ms | 118 | 382 | 79.4 ms |
| 50 | adapter | 500 | 212.9 ms | 322.2 ms | 338.9 ms | 1.7 ms | 343.0 ms | 0 | 0 | 79.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.7 ms | 1.6 ms | 1.9 ms | 54.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 24.8% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.0 ms | 54.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.6 ms | 1.1 ms | 25.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.7% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.1 ms | 54.1% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 0.9% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 24.0% |
| store | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 19.3% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 50.5% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.0 ms | 5.3% |
| publish | 500 | 0.4 ms | 0.9 ms | 1.7 ms | 23.2% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.6% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 4.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 58% of the measured latency; the remaining 1.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 52.3% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.0 ms | 4.9% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.2 ms | 22.3% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.2% |
| **pipeline** | 500 | 1.7 ms | 3.2 ms | 4.1 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 94.3 ms — the decomposition accounts for about 2% of the measured latency; the remaining 92.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 55.6% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.2 ms | 3.4% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.4 ms | 21.6% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 18.2% |
| **pipeline** | 500 | 1.4 ms | 3.0 ms | 4.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 198.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 196.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.8 ms | 58.3% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.1 ms | 2.3% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.2 ms | 20.6% |
| store | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 17.8% |
| **pipeline** | 500 | 1.2 ms | 3.1 ms | 4.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 212.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 211.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:45:15Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/6786 | 383 | 383 | 0/117 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8515 | 369 | 369 | 0/131 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0244% | 1/4095 | 409 | 409 | 0/91 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0644% | 4/6216 | 388 | 388 | 0/112 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.0 ms | 5.4 ms | -1.4 ms | 11.8 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.1 ms | 5.7 ms | -4.7 ms | 12.4 ms | 5 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 4.1 ms | -1.7 ms | 7.6 ms | 2 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.2 ms | 2.8 ms | 4.6 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 276 | -0.5 ms | 0.6 ms | 2.0 ms | -5.3 ms | 2.5 ms | 153 | 224 | 4.2 ms |
| 2 | adapter | 500 | 1.5 ms | 3.5 ms | 5.1 ms | -1.0 ms | 6.8 ms | 4 | 0 | 4.2 ms |
| 5 | basyx | 117 | -2.1 ms | -0.8 ms | 0.9 ms | -7.3 ms | 2.5 ms | 115 | 383 | 5.9 ms |
| 5 | adapter | 500 | 2.9 ms | 5.2 ms | 6.4 ms | -3.2 ms | 7.0 ms | 4 | 0 | 5.9 ms |
| 10 | basyx | 131 | -5.6 ms | -2.7 ms | -2.1 ms | -10.1 ms | -0.5 ms | 131 | 369 | 7.8 ms |
| 10 | adapter | 500 | 74.8 ms | 110.1 ms | 113.6 ms | 1.3 ms | 115.4 ms | 0 | 0 | 7.8 ms |
| 20 | basyx | 91 | -13.7 ms | -8.3 ms | 0.0 ms | -22.7 ms | 0.0 ms | 90 | 409 | 15.6 ms |
| 20 | adapter | 500 | 214.5 ms | 272.9 ms | 279.1 ms | 1.1 ms | 281.7 ms | 0 | 0 | 15.6 ms |
| 50 | basyx | 112 | -66.5 ms | -34.5 ms | -19.0 ms | -88.6 ms | -13.0 ms | 112 | 388 | 66.0 ms |
| 50 | adapter | 500 | 211.5 ms | 333.4 ms | 342.5 ms | 3.6 ms | 344.5 ms | 0 | 0 | 66.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.7 ms | 1.7 ms | 2.6 ms | 54.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.4 ms | 0.5 ms | 0.7 ms | 24.5% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.8% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.4 ms | 54.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.7 ms | 24.6% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.7% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.1 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 2.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 1.5 ms | 24.0% |
| store | 500 | 0.3 ms | 0.5 ms | 1.1 ms | 19.6% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 3.8 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 51.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.8 ms | 4.4% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.3 ms | 22.9% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.8% |
| **pipeline** | 500 | 1.6 ms | 3.0 ms | 3.8 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.9 ms — the decomposition accounts for about 56% of the measured latency; the remaining 1.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.5 ms | 0.8 ms | 4.5% |
| publish | 500 | 0.4 ms | 0.8 ms | 1.0 ms | 22.4% |
| store | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 19.4% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 3.7 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 74.8 ms — the decomposition accounts for about 2% of the measured latency; the remaining 73.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 54.0% |
| handoff | 500 | 0.0 ms | 0.6 ms | 1.6 ms | 4.0% |
| publish | 500 | 0.3 ms | 0.9 ms | 1.6 ms | 22.0% |
| store | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 18.8% |
| **pipeline** | 500 | 1.4 ms | 3.3 ms | 4.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 214.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 213.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.8 ms | 56.1% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.2 ms | 2.7% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.5 ms | 21.3% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 18.8% |
| **pipeline** | 500 | 1.3 ms | 3.1 ms | 5.1 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 211.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 210.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T17:47:35Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/47278 | 192 | 192 | 0/308 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0/129 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8128 | 372 | 372 | 0/128 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0244% | 1/4095 | 409 | 409 | 0/91 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.2381% | 17/7140 | 380 | 380 | 0/120 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 2.3 ms | 4.5 ms | -1.6 ms | 6.7 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.2 ms | 5.2 ms | -0.5 ms | 7.4 ms | 1 | 0 | 3.6 ms |
| 1 | basyx | 500 | 0.5 ms | 1.5 ms | 3.6 ms | -3.4 ms | 5.6 ms | 3 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.2 ms | 2.9 ms | 4.0 ms | -1.1 ms | 5.6 ms | 2 | 0 | 3.8 ms |
| 2 | basyx | 308 | -1.3 ms | 0.5 ms | 1.0 ms | -6.6 ms | 2.8 ms | 275 | 192 | 4.2 ms |
| 2 | adapter | 500 | 1.2 ms | 3.2 ms | 4.5 ms | 0.0 ms | 5.8 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 129 | -2.4 ms | -1.1 ms | -0.5 ms | -9.8 ms | -0.5 ms | 129 | 371 | 5.9 ms |
| 5 | adapter | 500 | 2.7 ms | 5.1 ms | 5.9 ms | -1.0 ms | 6.8 ms | 3 | 0 | 5.9 ms |
| 10 | basyx | 128 | -5.7 ms | -3.0 ms | -1.2 ms | -10.7 ms | -0.5 ms | 128 | 372 | 8.2 ms |
| 10 | adapter | 500 | 74.4 ms | 124.4 ms | 126.7 ms | 1.7 ms | 127.9 ms | 0 | 0 | 8.2 ms |
| 20 | basyx | 91 | -11.8 ms | -6.6 ms | -0.8 ms | -17.5 ms | -0.8 ms | 91 | 409 | 13.3 ms |
| 20 | adapter | 500 | 196.0 ms | 256.3 ms | 261.9 ms | 1.6 ms | 262.8 ms | 0 | 0 | 13.3 ms |
| 50 | basyx | 120 | -75.7 ms | -20.9 ms | -15.4 ms | -100.7 ms | -14.3 ms | 120 | 380 | 78.7 ms |
| 50 | adapter | 500 | 186.5 ms | 292.3 ms | 301.3 ms | 2.7 ms | 303.6 ms | 0 | 0 | 78.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 56.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.5 ms | 0.6 ms | 23.9% |
| store | 1000 | 0.3 ms | 0.4 ms | 0.4 ms | 18.1% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.2 ms | 55.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 24.4% |
| store | 500 | 0.3 ms | 0.4 ms | 0.5 ms | 18.5% |
| **pipeline** | 500 | 1.4 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.2 ms | 54.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.6 ms | 0.9% |
| publish | 500 | 0.3 ms | 0.6 ms | 2.1 ms | 23.8% |
| store | 500 | 0.3 ms | 0.4 ms | 0.7 ms | 18.5% |
| **pipeline** | 500 | 1.4 ms | 2.8 ms | 4.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 52.4% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.0 ms | 3.9% |
| publish | 500 | 0.4 ms | 0.7 ms | 1.1 ms | 22.7% |
| store | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 19.5% |
| **pipeline** | 500 | 1.6 ms | 2.9 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 60% of the measured latency; the remaining 1.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.5 ms | 52.8% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.4 ms | 4.6% |
| publish | 500 | 0.3 ms | 0.8 ms | 1.2 ms | 21.8% |
| store | 500 | 0.3 ms | 0.6 ms | 1.3 ms | 19.5% |
| **pipeline** | 500 | 1.6 ms | 3.2 ms | 4.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 74.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 72.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.5 ms | 56.6% |
| handoff | 500 | 0.0 ms | 0.4 ms | 0.6 ms | 2.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 21.4% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.1% |
| **pipeline** | 500 | 1.4 ms | 3.0 ms | 4.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 196.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 194.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.8 ms | 56.9% |
| handoff | 500 | 0.0 ms | 0.5 ms | 1.9 ms | 2.8% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.4 ms | 20.3% |
| store | 500 | 0.2 ms | 0.7 ms | 1.6 ms | 18.9% |
| **pipeline** | 500 | 1.2 ms | 3.4 ms | 6.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 186.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 185.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

