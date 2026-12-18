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

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:55:35Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34980 | 235 | 235 | 0/265 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0049% | 1/20301 | 298 | 298 | 0/202 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22155 | 289 | 289 | 0/211 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0043% | 1/23005 | 285 | 285 | 0/215 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1134% | 35/30876 | 251 | 251 | 0/249 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.5 ms | 8.1 ms | 9.1 ms | 4.8 ms | 21.0 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 1000 | 1.8 ms | 3.1 ms | 3.7 ms | 1.0 ms | 7.9 ms | 0 | 0 | 1.6 ms |
| 1 | basyx | 500 | 6.0 ms | 6.3 ms | 6.6 ms | 2.6 ms | 16.7 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.6 ms | 2.8 ms | 3.3 ms | -1.7 ms | 3.5 ms | 1 | 0 | 1.5 ms |
| 2 | basyx | 265 | 5.4 ms | 5.9 ms | 7.8 ms | 3.0 ms | 13.2 ms | 0 | 235 | 1.8 ms |
| 2 | adapter | 500 | 1.7 ms | 3.0 ms | 3.8 ms | 1.1 ms | 8.2 ms | 0 | 0 | 1.8 ms |
| 5 | basyx | 202 | 4.0 ms | 5.8 ms | 7.7 ms | 1.3 ms | 8.8 ms | 0 | 298 | 2.4 ms |
| 5 | adapter | 500 | 3.0 ms | 5.6 ms | 7.7 ms | 0.2 ms | 10.5 ms | 0 | 0 | 2.4 ms |
| 10 | basyx | 211 | 2.2 ms | 5.0 ms | 6.2 ms | -2.3 ms | 6.9 ms | 41 | 289 | 2.7 ms |
| 10 | adapter | 500 | 116.2 ms | 173.1 ms | 176.3 ms | 2.8 ms | 179.1 ms | 0 | 0 | 2.7 ms |
| 20 | basyx | 215 | -3.5 ms | 4.9 ms | 23.2 ms | -11.3 ms | 36.7 ms | 173 | 285 | 7.9 ms |
| 20 | adapter | 500 | 193.6 ms | 272.4 ms | 281.3 ms | 3.4 ms | 283.6 ms | 0 | 0 | 7.9 ms |
| 50 | basyx | 249 | -32.3 ms | 0.4 ms | 4.8 ms | -62.8 ms | 5.7 ms | 236 | 251 | 39.0 ms |
| 50 | adapter | 500 | 233.2 ms | 371.4 ms | 377.5 ms | 2.3 ms | 378.7 ms | 0 | 0 | 39.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 1.0 ms | 1.9 ms | 2.2 ms | 53.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 1.1 ms | 1.3 ms | 26.7% |
| store | 1000 | 0.3 ms | 0.8 ms | 1.1 ms | 18.0% |
| **pipeline** | 1000 | 1.9 ms | 3.2 ms | 3.9 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 1.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 501 | 1.0 ms | 1.9 ms | 2.3 ms | 59.6% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.4 ms | 0.6 ms | 0.8 ms | 23.5% |
| store | 501 | 0.3 ms | 0.4 ms | 0.5 ms | 15.3% |
| **pipeline** | 501 | 1.7 ms | 2.8 ms | 3.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 63.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.8 ms | 20.2% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.3% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 85% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.3 ms | 65.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.6 ms | 1.0% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.9 ms | 17.7% |
| store | 500 | 0.2 ms | 0.5 ms | 1.2 ms | 15.1% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.6 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 3.0 ms — the decomposition accounts for about 50% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 65.5% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.6 ms | 1.5% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 17.6% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 14.4% |
| **pipeline** | 500 | 1.4 ms | 2.8 ms | 3.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 116.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 114.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 66.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.2 ms | 1.9% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 17.0% |
| store | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 13.7% |
| **pipeline** | 500 | 1.4 ms | 3.0 ms | 3.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 193.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 192.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.3 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.4 ms | 1.0 ms | 2.1% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 15.8% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 13.3% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 233.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 231.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:57:59Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/34716 | 236 | 236 | 0/264 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/20503 | 297 | 297 | 0/203 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0047% | 1/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18528 | 307 | 307 | 0/193 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.1139% | 25/21945 | 290 | 290 | 0/210 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.9 ms | 6.1 ms | 4.4 ms | 12.3 ms | 0 | 0 | 1.3 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.6 ms | 3.0 ms | 1.0 ms | 6.1 ms | 0 | 0 | 1.3 ms |
| 1 | basyx | 500 | 5.6 ms | 5.8 ms | 5.8 ms | 4.6 ms | 13.1 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.4 ms | 2.5 ms | 3.0 ms | 0.9 ms | 4.5 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 264 | 5.1 ms | 5.5 ms | 5.7 ms | 3.3 ms | 11.9 ms | 0 | 236 | 1.8 ms |
| 2 | adapter | 500 | 1.7 ms | 3.0 ms | 3.8 ms | 0.8 ms | 4.1 ms | 0 | 0 | 1.8 ms |
| 5 | basyx | 203 | 3.7 ms | 4.7 ms | 5.1 ms | 1.0 ms | 7.9 ms | 0 | 297 | 2.3 ms |
| 5 | adapter | 500 | 2.7 ms | 5.0 ms | 6.0 ms | 0.5 ms | 6.4 ms | 0 | 0 | 2.3 ms |
| 10 | basyx | 206 | 1.8 ms | 4.4 ms | 5.8 ms | -1.4 ms | 7.1 ms | 15 | 294 | 2.9 ms |
| 10 | adapter | 500 | 102.9 ms | 166.8 ms | 172.0 ms | 2.6 ms | 175.4 ms | 0 | 0 | 2.9 ms |
| 20 | basyx | 193 | -38.4 ms | -5.1 ms | 1.4 ms | -59.4 ms | 1.7 ms | 190 | 307 | 40.9 ms |
| 20 | adapter | 500 | 172.9 ms | 332.8 ms | 348.9 ms | 1.9 ms | 350.6 ms | 0 | 0 | 40.9 ms |
| 50 | basyx | 210 | -61.7 ms | -7.5 ms | -2.3 ms | -101.6 ms | -2.0 ms | 210 | 290 | 65.5 ms |
| 50 | adapter | 500 | 201.3 ms | 325.0 ms | 339.5 ms | 3.6 ms | 344.3 ms | 0 | 0 | 65.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 1000 | 0.9 ms | 2.0 ms | 2.2 ms | 68.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 18.3% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 11.7% |
| **pipeline** | 1000 | 1.4 ms | 2.6 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 501 | 0.9 ms | 1.9 ms | 2.2 ms | 68.6% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.3 ms | 0.4 ms | 0.6 ms | 17.9% |
| store | 501 | 0.2 ms | 0.2 ms | 0.4 ms | 11.9% |
| **pipeline** | 501 | 1.4 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 71.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 15.9% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.2% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 74.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 13.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.8% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 45% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 71.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 15.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 12.0% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 102.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 101.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 71.2% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 15.0% |
| store | 500 | 0.2 ms | 0.3 ms | 0.7 ms | 12.0% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 172.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 171.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.2 ms | 70.8% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 1.1% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.8% |
| store | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 12.4% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 201.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 200.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:00:19Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33930 | 239 | 239 | 0/261 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/20910 | 295 | 295 | 0/205 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0046% | 1/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0357% | 9/25200 | 275 | 275 | 0/225 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.6 ms | 5.7 ms | 5.8 ms | 4.5 ms | 8.9 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.6 ms | 3.1 ms | 0.7 ms | 8.8 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.7 ms | 4.4 ms | 12.1 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.6 ms | 2.9 ms | 0.7 ms | 3.1 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 261 | 5.0 ms | 5.5 ms | 5.6 ms | 3.6 ms | 11.4 ms | 0 | 239 | 1.7 ms |
| 2 | adapter | 500 | 1.6 ms | 3.1 ms | 3.9 ms | 0.8 ms | 11.7 ms | 0 | 0 | 1.7 ms |
| 5 | basyx | 205 | 3.6 ms | 5.0 ms | 7.0 ms | 0.5 ms | 8.4 ms | 0 | 295 | 2.3 ms |
| 5 | adapter | 500 | 2.5 ms | 4.6 ms | 5.0 ms | 0.6 ms | 6.1 ms | 0 | 0 | 2.3 ms |
| 10 | basyx | 198 | 1.8 ms | 5.0 ms | 6.8 ms | -2.0 ms | 9.9 ms | 21 | 302 | 2.8 ms |
| 10 | adapter | 500 | 107.6 ms | 187.1 ms | 189.7 ms | 2.1 ms | 191.6 ms | 0 | 0 | 2.8 ms |
| 20 | basyx | 209 | -29.1 ms | -3.1 ms | 1.1 ms | -46.0 ms | 2.3 ms | 204 | 291 | 32.6 ms |
| 20 | adapter | 500 | 206.2 ms | 324.2 ms | 335.9 ms | 1.4 ms | 338.2 ms | 0 | 0 | 32.6 ms |
| 50 | basyx | 225 | -101.2 ms | -7.2 ms | -0.5 ms | -125.8 ms | 4.1 ms | 223 | 275 | 104.5 ms |
| 50 | adapter | 500 | 189.8 ms | 327.1 ms | 338.1 ms | 1.8 ms | 341.9 ms | 0 | 0 | 104.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 2.0 ms | 2.3 ms | 68.8% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 17.7% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.9% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 501 | 0.9 ms | 2.0 ms | 2.4 ms | 68.9% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.5 ms | 17.3% |
| store | 501 | 0.2 ms | 0.2 ms | 0.4 ms | 12.2% |
| **pipeline** | 501 | 1.4 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 71.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 15.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.0 ms | 75.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 13.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.1% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.5 ms — the decomposition accounts for about 47% of the measured latency; the remaining 1.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 73.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.2% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 107.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 106.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.2 ms | 72.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 14.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.3% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 206.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 205.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 1.9 ms | 71.4% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 14.5% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 12.3% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 3.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 189.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 188.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:02:39Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/32640 | 244 | 244 | 0/256 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/18915 | 305 | 305 | 0/195 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23220 | 284 | 284 | 0/216 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0349% | 10/28680 | 260 | 260 | 0/240 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.8 ms | 4.2 ms | 10.4 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 2.9 ms | 0.5 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.4 ms | 7.8 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 2.8 ms | 0.7 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 256 | 5.0 ms | 5.2 ms | 7.1 ms | 3.4 ms | 17.5 ms | 0 | 244 | 1.8 ms |
| 2 | adapter | 500 | 1.6 ms | 3.1 ms | 3.6 ms | 0.9 ms | 17.3 ms | 0 | 0 | 1.8 ms |
| 5 | basyx | 195 | 3.7 ms | 4.6 ms | 5.1 ms | 1.9 ms | 5.2 ms | 0 | 305 | 2.3 ms |
| 5 | adapter | 500 | 2.8 ms | 5.0 ms | 5.9 ms | 0.8 ms | 6.5 ms | 0 | 0 | 2.3 ms |
| 10 | basyx | 198 | 1.5 ms | 5.1 ms | 11.0 ms | -2.9 ms | 11.3 ms | 23 | 302 | 2.9 ms |
| 10 | adapter | 500 | 113.8 ms | 180.8 ms | 186.6 ms | 1.8 ms | 188.3 ms | 0 | 0 | 2.9 ms |
| 20 | basyx | 216 | -34.8 ms | -3.0 ms | 1.0 ms | -44.4 ms | 3.6 ms | 212 | 284 | 38.6 ms |
| 20 | adapter | 500 | 160.4 ms | 304.4 ms | 312.7 ms | 2.0 ms | 315.3 ms | 0 | 0 | 38.6 ms |
| 50 | basyx | 240 | -87.0 ms | -8.4 ms | -1.8 ms | -141.8 ms | 0.4 ms | 238 | 260 | 92.3 ms |
| 50 | adapter | 500 | 194.1 ms | 303.4 ms | 315.0 ms | 3.0 ms | 318.5 ms | 0 | 0 | 92.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.2 ms | 69.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.4% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 12.1% |
| **pipeline** | 1000 | 1.4 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 501 | 0.9 ms | 1.9 ms | 2.1 ms | 70.4% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.4 ms | 0.5 ms | 16.8% |
| store | 501 | 0.2 ms | 0.2 ms | 0.4 ms | 11.3% |
| **pipeline** | 501 | 1.3 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.1 ms | 72.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 15.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.7% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 72.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 14.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.3% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.8 ms — the decomposition accounts for about 44% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 73.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 14.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 113.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 112.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.2 ms | 73.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.2% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 160.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 159.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.8 ms | 1.3 ms | 2.1 ms | 72.9% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.6 ms | 1.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.0 ms | 13.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.3% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 3.5 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 194.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 193.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-rename (kafka)

Probe element `OrderingNest.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T14:05:00Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 501 | 500 | 0.0000% | 0/124750 | 1 | 0 | 0/500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 501 | 501 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/33153 | 242 | 242 | 0/258 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/17578 | 312 | 312 | 0/188 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/23653 | 282 | 282 | 0/218 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0079% | 2/25200 | 275 | 275 | 0/225 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0077% | 2/26106 | 271 | 271 | 0/229 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.9 ms | 4.2 ms | 10.9 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.5 ms | 3.0 ms | 0.9 ms | 10.7 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.5 ms | 11.3 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.5 ms | 0.9 ms | 2.6 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 258 | 5.1 ms | 5.2 ms | 5.5 ms | 3.3 ms | 5.6 ms | 0 | 242 | 1.8 ms |
| 2 | adapter | 500 | 1.6 ms | 2.9 ms | 3.2 ms | 0.2 ms | 3.8 ms | 0 | 0 | 1.8 ms |
| 5 | basyx | 188 | 3.7 ms | 4.6 ms | 5.8 ms | 0.7 ms | 7.5 ms | 0 | 312 | 2.4 ms |
| 5 | adapter | 500 | 2.7 ms | 4.8 ms | 5.6 ms | 1.0 ms | 6.8 ms | 0 | 0 | 2.4 ms |
| 10 | basyx | 218 | 1.6 ms | 5.1 ms | 5.9 ms | -1.8 ms | 8.7 ms | 25 | 282 | 2.6 ms |
| 10 | adapter | 500 | 102.2 ms | 178.0 ms | 182.7 ms | 2.9 ms | 183.5 ms | 0 | 0 | 2.6 ms |
| 20 | basyx | 225 | -21.4 ms | -1.1 ms | 5.6 ms | -36.5 ms | 5.7 ms | 216 | 275 | 25.4 ms |
| 20 | adapter | 500 | 155.8 ms | 307.7 ms | 317.7 ms | 4.1 ms | 318.6 ms | 0 | 0 | 25.4 ms |
| 50 | basyx | 229 | -91.3 ms | -17.5 ms | -1.6 ms | -105.8 ms | 2.3 ms | 228 | 271 | 95.9 ms |
| 50 | adapter | 500 | 162.3 ms | 289.0 ms | 299.0 ms | 2.3 ms | 301.3 ms | 0 | 0 | 95.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.1 ms | 69.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.2% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.6% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 501 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 501 | 0.9 ms | 1.8 ms | 1.9 ms | 70.3% |
| handoff | 501 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 501 | 0.2 ms | 0.3 ms | 0.4 ms | 16.7% |
| store | 501 | 0.2 ms | 0.2 ms | 0.3 ms | 11.6% |
| **pipeline** | 501 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 501; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 72.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 14.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.6% |
| **pipeline** | 500 | 1.3 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 78% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 74.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 13.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 10.5% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 44% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 75.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 13.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 10.2% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 102.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 101.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.0 ms | 72.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 11.9% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 155.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 154.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.8 ms | 1.4 ms | 1.9 ms | 74.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 13.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.1% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 162.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 161.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

