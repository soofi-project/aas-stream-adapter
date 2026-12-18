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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T12:52:57Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/36046 | 231 | 231 | 0/269 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0047% | 1/21321 | 293 | 293 | 0/207 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22791 | 286 | 286 | 0/214 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0046% | 1/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0368% | 11/29890 | 255 | 255 | 0/245 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 6.5 ms | 8.0 ms | 9.2 ms | 4.4 ms | 17.3 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 1000 | 1.7 ms | 2.9 ms | 3.5 ms | 0.6 ms | 17.0 ms | 0 | 0 | 1.6 ms |
| 1 | basyx | 500 | 6.0 ms | 6.3 ms | 6.8 ms | 4.7 ms | 23.5 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.5 ms | 2.5 ms | 3.0 ms | 1.0 ms | 3.1 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 269 | 5.4 ms | 6.0 ms | 9.9 ms | 3.7 ms | 11.0 ms | 0 | 231 | 1.8 ms |
| 2 | adapter | 500 | 1.7 ms | 3.2 ms | 3.7 ms | 0.8 ms | 5.2 ms | 0 | 0 | 1.8 ms |
| 5 | basyx | 207 | 3.9 ms | 5.5 ms | 8.2 ms | 1.5 ms | 9.4 ms | 0 | 293 | 2.2 ms |
| 5 | adapter | 500 | 3.3 ms | 6.3 ms | 9.2 ms | 0.6 ms | 12.1 ms | 0 | 0 | 2.2 ms |
| 10 | basyx | 214 | 1.9 ms | 5.9 ms | 9.2 ms | -2.4 ms | 12.3 ms | 40 | 286 | 2.7 ms |
| 10 | adapter | 500 | 128.2 ms | 186.4 ms | 188.9 ms | 2.2 ms | 191.1 ms | 0 | 0 | 2.7 ms |
| 20 | basyx | 209 | -4.3 ms | 5.6 ms | 32.6 ms | -16.2 ms | 33.2 ms | 165 | 291 | 8.3 ms |
| 20 | adapter | 500 | 217.9 ms | 257.6 ms | 262.9 ms | 2.2 ms | 264.1 ms | 0 | 0 | 8.3 ms |
| 50 | basyx | 245 | -16.3 ms | 5.7 ms | 28.7 ms | -34.2 ms | 32.6 ms | 219 | 255 | 24.8 ms |
| 50 | adapter | 500 | 199.9 ms | 284.6 ms | 296.3 ms | 3.4 ms | 299.1 ms | 0 | 0 | 24.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 53.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.5 ms | 1.0 ms | 1.3 ms | 27.3% |
| store | 1000 | 0.3 ms | 0.7 ms | 0.9 ms | 18.1% |
| **pipeline** | 1000 | 1.8 ms | 3.0 ms | 3.5 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 60.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.4 ms | 0.5 ms | 0.6 ms | 22.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 14.9% |
| **pipeline** | 500 | 1.5 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 61.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.3 ms | 0.6 ms | 0.8 ms | 21.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 15.7% |
| **pipeline** | 500 | 1.5 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 86% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.3% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.6 ms | 66.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.3% |
| store | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.0% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 3.3 ms — the decomposition accounts for about 46% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 68.1% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.3% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 16.4% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 13.1% |
| **pipeline** | 500 | 1.4 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 128.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 126.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.1 ms | 67.4% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.0 ms | 2.0% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.2 ms | 16.1% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 13.5% |
| **pipeline** | 500 | 1.2 ms | 2.9 ms | 3.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 217.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 216.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.3 ms | 66.1% |
| handoff | 500 | 0.0 ms | 0.3 ms | 0.7 ms | 1.8% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 16.7% |
| store | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 14.5% |
| **pipeline** | 500 | 1.3 ms | 2.8 ms | 3.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 199.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 198.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T12:55:20Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0055% | 1/18145 | 309 | 309 | 0/191 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0082% | 2/24531 | 278 | 278 | 0/222 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0047% | 1/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0338% | 8/23653 | 282 | 282 | 0/218 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.7 ms | 5.9 ms | 6.1 ms | 4.7 ms | 13.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.4 ms | 2.8 ms | 0.9 ms | 3.5 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.6 ms | 5.7 ms | 5.8 ms | 4.3 ms | 15.5 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.3 ms | 2.4 ms | 2.7 ms | 0.8 ms | 3.2 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 254 | 5.1 ms | 5.3 ms | 6.8 ms | 3.5 ms | 12.9 ms | 0 | 246 | 1.8 ms |
| 2 | adapter | 500 | 1.7 ms | 3.3 ms | 3.8 ms | 0.8 ms | 4.0 ms | 0 | 0 | 1.8 ms |
| 5 | basyx | 191 | 3.7 ms | 4.8 ms | 5.1 ms | 1.6 ms | 7.0 ms | 0 | 309 | 2.2 ms |
| 5 | adapter | 500 | 2.7 ms | 5.3 ms | 6.2 ms | 0.7 ms | 7.1 ms | 0 | 0 | 2.2 ms |
| 10 | basyx | 222 | 1.8 ms | 4.8 ms | 10.6 ms | -2.4 ms | 12.2 ms | 23 | 278 | 2.8 ms |
| 10 | adapter | 500 | 109.5 ms | 192.0 ms | 195.1 ms | 12.0 ms | 196.1 ms | 0 | 0 | 2.8 ms |
| 20 | basyx | 206 | -30.1 ms | -3.9 ms | 2.1 ms | -45.9 ms | 2.7 ms | 202 | 294 | 35.0 ms |
| 20 | adapter | 500 | 189.7 ms | 337.1 ms | 350.7 ms | 4.0 ms | 356.4 ms | 0 | 0 | 35.0 ms |
| 50 | basyx | 218 | -67.4 ms | -8.5 ms | -1.5 ms | -105.6 ms | 0.6 ms | 216 | 282 | 72.3 ms |
| 50 | adapter | 500 | 193.6 ms | 345.4 ms | 359.4 ms | 2.7 ms | 362.5 ms | 0 | 0 | 72.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 66.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.3% |
| store | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 12.9% |
| **pipeline** | 1000 | 1.4 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 69.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 17.3% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.8% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.4 ms | 70.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 15.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.2% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 81% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 70.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 15.2% |
| store | 500 | 0.2 ms | 0.3 ms | 0.7 ms | 12.7% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 47% of the measured latency; the remaining 1.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 72.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 14.5% |
| store | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 11.8% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 109.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 108.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.2 ms | 72.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 1.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.1 ms | 14.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.8% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 189.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 188.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.1 ms | 71.7% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 1.0% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.2 ms | 14.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 193.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 192.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T12:57:40Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/39060 | 220 | 220 | 0/280 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/21945 | 290 | 290 | 0/210 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/28441 | 261 | 261 | 0/239 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0104% | 2/19306 | 303 | 303 | 0/197 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0205% | 4/19503 | 302 | 302 | 0/198 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.7 ms | 5.8 ms | 4.5 ms | 16.3 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 0.9 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 5.0 ms | 13.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.3 ms | 2.3 ms | 2.6 ms | 0.7 ms | 3.3 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 280 | 4.9 ms | 5.5 ms | 5.6 ms | 3.3 ms | 10.7 ms | 0 | 220 | 1.7 ms |
| 2 | adapter | 500 | 1.5 ms | 2.7 ms | 3.0 ms | 0.2 ms | 3.5 ms | 0 | 0 | 1.7 ms |
| 5 | basyx | 210 | 3.4 ms | 4.6 ms | 5.5 ms | 1.0 ms | 11.4 ms | 0 | 290 | 2.1 ms |
| 5 | adapter | 500 | 2.7 ms | 5.9 ms | 17.4 ms | 0.5 ms | 18.8 ms | 0 | 0 | 2.1 ms |
| 10 | basyx | 239 | 1.9 ms | 5.4 ms | 7.7 ms | -1.3 ms | 10.1 ms | 22 | 261 | 2.8 ms |
| 10 | adapter | 500 | 137.6 ms | 210.3 ms | 214.8 ms | 2.2 ms | 215.7 ms | 0 | 0 | 2.8 ms |
| 20 | basyx | 197 | -33.6 ms | -7.3 ms | 0.5 ms | -49.9 ms | 2.5 ms | 194 | 303 | 38.1 ms |
| 20 | adapter | 500 | 184.6 ms | 345.2 ms | 358.3 ms | 2.0 ms | 360.8 ms | 0 | 0 | 38.1 ms |
| 50 | basyx | 198 | -79.0 ms | -9.7 ms | -3.7 ms | -106.4 ms | -3.0 ms | 198 | 302 | 82.0 ms |
| 50 | adapter | 500 | 214.1 ms | 349.5 ms | 363.4 ms | 2.4 ms | 366.7 ms | 0 | 0 | 82.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 1.9 ms | 69.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.3% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 12.2% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 69.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 16.5% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.1% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 1.9 ms | 72.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 15.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.9% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.5 ms — the decomposition accounts for about 84% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 73.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 14.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.4% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.7 ms — the decomposition accounts for about 45% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.4 ms | 72.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 14.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.4% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 137.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 136.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 73.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 14.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 3.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 184.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 183.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.0 ms | 71.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.9% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 214.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 213.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T12:59:59Z.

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
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/37401 | 226 | 226 | 0/274 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22578 | 287 | 287 | 0/213 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/25200 | 275 | 275 | 0/225 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/21115 | 294 | 294 | 0/206 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0096% | 2/20910 | 295 | 295 | 0/205 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 5.7 ms | 4.4 ms | 20.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.4 ms | 2.6 ms | 0.6 ms | 12.1 ms | 0 | 0 | 1.5 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.6 ms | 4.5 ms | 6.0 ms | 0 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.2 ms | 2.3 ms | 2.3 ms | 0.6 ms | 2.9 ms | 0 | 0 | 1.5 ms |
| 2 | basyx | 274 | 4.9 ms | 5.4 ms | 5.4 ms | 3.3 ms | 5.6 ms | 0 | 226 | 1.7 ms |
| 2 | adapter | 500 | 1.4 ms | 2.7 ms | 2.9 ms | 0.5 ms | 3.6 ms | 0 | 0 | 1.7 ms |
| 5 | basyx | 213 | 3.4 ms | 4.6 ms | 12.5 ms | 1.3 ms | 20.2 ms | 0 | 287 | 2.1 ms |
| 5 | adapter | 500 | 3.1 ms | 8.2 ms | 20.6 ms | 0.9 ms | 23.0 ms | 0 | 0 | 2.1 ms |
| 10 | basyx | 225 | 1.7 ms | 4.7 ms | 5.6 ms | -1.7 ms | 7.2 ms | 29 | 275 | 3.1 ms |
| 10 | adapter | 500 | 119.6 ms | 203.3 ms | 208.0 ms | 1.8 ms | 209.9 ms | 0 | 0 | 3.1 ms |
| 20 | basyx | 206 | -27.8 ms | -5.8 ms | -0.3 ms | -43.0 ms | 3.0 ms | 205 | 294 | 32.3 ms |
| 20 | adapter | 500 | 169.6 ms | 314.2 ms | 326.5 ms | 1.8 ms | 329.0 ms | 0 | 0 | 32.3 ms |
| 50 | basyx | 205 | -103.4 ms | -8.4 ms | 0.3 ms | -127.5 ms | 4.5 ms | 202 | 295 | 107.2 ms |
| 50 | adapter | 500 | 185.5 ms | 353.7 ms | 370.7 ms | 1.7 ms | 374.3 ms | 0 | 0 | 107.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 70.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 16.6% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.4 ms | 11.5% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 1.9 ms | 69.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 16.7% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.3% |
| **pipeline** | 500 | 1.3 ms | 2.2 ms | 2.3 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 1.9 ms | 70.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 15.3% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.7% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 87% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.3 ms | 73.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 14.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 3.1 ms — the decomposition accounts for about 43% of the measured latency; the remaining 1.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 72.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.3% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 119.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 118.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.9% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.2 ms | 72.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.2 ms | 14.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.5% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 169.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 168.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.6 ms | 2.3 ms | 75.0% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 0.9% |
| publish | 500 | 0.1 ms | 0.5 ms | 1.2 ms | 13.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 9.2% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 185.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 184.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:02:20Z.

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
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/24531 | 278 | 278 | 0/222 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/21736 | 291 | 291 | 0/209 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0105% | 2/19110 | 304 | 304 | 0/196 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/22366 | 288 | 288 | 0/212 | 0 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 5.5 ms | 5.6 ms | 5.7 ms | 4.2 ms | 11.4 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.3 ms | 2.5 ms | 2.6 ms | 0.7 ms | 3.1 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 5.5 ms | 5.6 ms | 5.7 ms | 4.3 ms | 21.4 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.3 ms | 2.5 ms | 2.6 ms | 0.9 ms | 3.0 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 268 | 4.9 ms | 5.4 ms | 5.6 ms | 3.5 ms | 11.0 ms | 0 | 232 | 1.6 ms |
| 2 | adapter | 500 | 1.6 ms | 3.1 ms | 3.4 ms | 0.6 ms | 4.0 ms | 0 | 0 | 1.6 ms |
| 5 | basyx | 222 | 3.4 ms | 4.6 ms | 5.1 ms | 1.3 ms | 5.7 ms | 0 | 278 | 2.0 ms |
| 5 | adapter | 500 | 2.3 ms | 4.1 ms | 4.5 ms | 0.2 ms | 6.2 ms | 0 | 0 | 2.0 ms |
| 10 | basyx | 209 | 1.6 ms | 4.1 ms | 5.4 ms | -1.7 ms | 6.3 ms | 33 | 291 | 3.0 ms |
| 10 | adapter | 500 | 93.5 ms | 175.2 ms | 178.9 ms | 4.0 ms | 181.3 ms | 0 | 0 | 3.0 ms |
| 20 | basyx | 196 | -28.7 ms | -3.5 ms | 0.6 ms | -43.9 ms | 1.8 ms | 192 | 304 | 32.6 ms |
| 20 | adapter | 500 | 160.7 ms | 344.1 ms | 355.0 ms | 1.8 ms | 358.5 ms | 0 | 0 | 32.6 ms |
| 50 | basyx | 212 | -90.7 ms | -11.0 ms | -3.7 ms | -114.3 ms | 0.1 ms | 211 | 288 | 93.3 ms |
| 50 | adapter | 500 | 187.9 ms | 343.3 ms | 360.1 ms | 2.3 ms | 363.2 ms | 0 | 0 | 93.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.0 ms | 71.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.4 ms | 15.7% |
| store | 1000 | 0.2 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 71.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 15.6% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 11.2% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 100% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 72.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 14.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.9 ms | 12.0% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 82% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 1.9 ms | 74.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 13.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.8% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 50% of the measured latency; the remaining 1.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 72.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 14.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 12.2% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 93.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 92.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.1 ms | 73.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 14.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 160.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 159.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.1 ms | 74.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.1 ms | 0.5 ms | 1.3 ms | 13.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.2% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 187.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 186.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

