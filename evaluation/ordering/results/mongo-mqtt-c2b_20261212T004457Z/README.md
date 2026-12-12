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

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:44:57Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/43660 | 204 | 204 | 0/0 | 296 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14706 | 328 | 328 | 0/0 | 172 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0283% | 3/10585 | 354 | 354 | 0/0 | 146 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 490 | 0.0898% | 5/5565 | 394 | 384 | 0/0 | 106 | 0 | 10 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 433 | 0.4688% | 51/10878 | 352 | 285 | 0/0 | 148 | 0 | 67 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 4.4 ms | 6.4 ms | 0.0 ms | 11.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.6 ms | 5.4 ms | 0.0 ms | 10.0 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.1 ms | 1.7 ms | 5.5 ms | -2.4 ms | 7.4 ms | 1 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.1 ms | 2.3 ms | 5.5 ms | -2.4 ms | 7.4 ms | 1 | 0 | 3.6 ms |
| 2 | basyx | 296 | -0.5 ms | 1.5 ms | 3.6 ms | -6.3 ms | 5.5 ms | 167 | 204 | 4.1 ms |
| 2 | adapter | 500 | 1.1 ms | 2.7 ms | 4.0 ms | 0.0 ms | 6.8 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 172 | -1.6 ms | 1.0 ms | 1.8 ms | -5.3 ms | 2.6 ms | 149 | 328 | 5.0 ms |
| 5 | adapter | 500 | 1.9 ms | 3.9 ms | 5.1 ms | 0.0 ms | 6.4 ms | 0 | 0 | 5.0 ms |
| 10 | basyx | 146 | -4.7 ms | 0.0 ms | 10.3 ms | -9.3 ms | 22.1 ms | 137 | 354 | 7.4 ms |
| 10 | adapter | 500 | 13.1 ms | 20.7 ms | 23.9 ms | 0.5 ms | 27.0 ms | 0 | 0 | 7.4 ms |
| 20 | basyx | 106 | -8.4 ms | -0.5 ms | 28.9 ms | -13.9 ms | 30.8 ms | 101 | 394 | 11.1 ms |
| 20 | adapter | 500 | 76.6 ms | 109.9 ms | 116.4 ms | 3.2 ms | 117.6 ms | 0 | 0 | 11.1 ms |
| 50 | basyx | 148 | -17.6 ms | 48.8 ms | 54.8 ms | -23.9 ms | 55.5 ms | 130 | 352 | 20.1 ms |
| 50 | adapter | 500 | 54.4 ms | 97.4 ms | 105.7 ms | 2.1 ms | 107.4 ms | 0 | 0 | 20.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.5% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 65.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 20.5% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.6% |
| **pipeline** | 1000 | 1.2 ms | 2.2 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 2.4% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 65.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 19.4% |
| store | 500 | 0.2 ms | 0.2 ms | 0.3 ms | 12.3% |
| **pipeline** | 500 | 1.2 ms | 2.1 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.3% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 65.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 19.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.8% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 65.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.4% |
| publish | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 19.8% |
| store | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 12.8% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 68% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.6 ms | 65.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.5 ms | 1.1% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 20.1% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 11.8% |
| **pipeline** | 500 | 1.4 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 13.1 ms — the decomposition accounts for about 10% of the measured latency; the remaining 11.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.8 ms | 68.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.2 ms | 18.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 10.6% |
| **pipeline** | 500 | 1.3 ms | 2.8 ms | 3.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 76.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 75.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.2 ms | 69.3% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.3% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.5 ms | 18.1% |
| store | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 9.9% |
| **pipeline** | 500 | 1.1 ms | 3.2 ms | 4.7 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 54.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 53.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:47:19Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/35511 | 233 | 233 | 0/0 | 267 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14365 | 330 | 330 | 0/0 | 170 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0192% | 2/10440 | 355 | 355 | 0/0 | 145 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 489 | 0.0777% | 4/5151 | 398 | 387 | 0/0 | 102 | 0 | 11 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 373 | 0.3273% | 14/4278 | 407 | 280 | 0/0 | 93 | 0 | 127 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.0 ms | 1.5 ms | 5.3 ms | 0.0 ms | 6.2 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.0 ms | 2.4 ms | 5.4 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.9 ms | 1.2 ms | 4.8 ms | 0.0 ms | 9.8 ms | 0 | 0 | 4.0 ms |
| 1 | adapter | 500 | 1.0 ms | 2.4 ms | 5.2 ms | 0.5 ms | 7.4 ms | 0 | 0 | 4.0 ms |
| 2 | basyx | 267 | 0.5 ms | 1.0 ms | 2.7 ms | -4.0 ms | 6.6 ms | 95 | 233 | 4.2 ms |
| 2 | adapter | 500 | 1.2 ms | 3.3 ms | 5.1 ms | 0.0 ms | 8.1 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 170 | -1.8 ms | -0.5 ms | 1.0 ms | -16.3 ms | 1.9 ms | 163 | 330 | 5.2 ms |
| 5 | adapter | 500 | 2.0 ms | 3.8 ms | 4.4 ms | 0.0 ms | 5.0 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 145 | -4.8 ms | -2.1 ms | -1.1 ms | -9.7 ms | -0.6 ms | 145 | 355 | 7.3 ms |
| 10 | adapter | 500 | 37.7 ms | 47.7 ms | 48.9 ms | 0.6 ms | 51.0 ms | 0 | 0 | 7.3 ms |
| 20 | basyx | 102 | -8.5 ms | 11.9 ms | 19.3 ms | -15.4 ms | 20.1 ms | 93 | 398 | 10.9 ms |
| 20 | adapter | 500 | 137.1 ms | 167.3 ms | 170.0 ms | 1.0 ms | 172.3 ms | 0 | 0 | 10.9 ms |
| 50 | basyx | 93 | -24.1 ms | 1.0 ms | 44.8 ms | -44.8 ms | 44.8 ms | 87 | 407 | 23.5 ms |
| 50 | adapter | 500 | 157.7 ms | 195.2 ms | 206.5 ms | 1.0 ms | 209.7 ms | 0 | 0 | 23.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.4% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 67.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 19.0% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.1% |
| **pipeline** | 1000 | 1.2 ms | 2.2 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 68.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.7% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 67.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 18.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.5% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.2 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 66.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 18.9% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 2.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 60% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.4 ms | 66.7% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.0% |
| publish | 500 | 0.2 ms | 0.7 ms | 0.9 ms | 19.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.3% |
| **pipeline** | 500 | 1.3 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 37.7 ms — the decomposition accounts for about 3% of the measured latency; the remaining 36.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.2 ms | 69.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.2 ms | 18.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.1% |
| **pipeline** | 500 | 1.1 ms | 2.5 ms | 3.6 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 137.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 136.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.9 ms | 70.6% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.6 ms | 1.1% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.2 ms | 17.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 9.8% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 4.5 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 157.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 156.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:49:38Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/48205 | 189 | 189 | 0/0 | 311 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0171% | 3/17578 | 312 | 312 | 0/0 | 188 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0121% | 1/8256 | 371 | 371 | 0/0 | 129 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 490 | 0.1069% | 4/3741 | 413 | 403 | 0/0 | 87 | 0 | 10 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 431 | 0.2686% | 17/6328 | 387 | 318 | 0/0 | 113 | 0 | 69 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.2 ms | 4.8 ms | -2.8 ms | 7.8 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.8 ms | 2.4 ms | 5.0 ms | 0.0 ms | 7.9 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 4.2 ms | 0.0 ms | 6.0 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.5 ms | 2.3 ms | 4.0 ms | 0.0 ms | 6.5 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 311 | -1.2 ms | 0.5 ms | 1.1 ms | -5.5 ms | 4.2 ms | 265 | 189 | 4.3 ms |
| 2 | adapter | 500 | 1.0 ms | 2.6 ms | 3.6 ms | 0.0 ms | 6.0 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 188 | -2.1 ms | -0.5 ms | 4.2 ms | -18.5 ms | 7.2 ms | 179 | 312 | 5.2 ms |
| 5 | adapter | 500 | 1.8 ms | 3.7 ms | 4.6 ms | -12.4 ms | 7.6 ms | 10 | 0 | 5.2 ms |
| 10 | basyx | 129 | -4.7 ms | -2.1 ms | -1.4 ms | -10.5 ms | -0.5 ms | 129 | 371 | 7.5 ms |
| 10 | adapter | 500 | 18.8 ms | 23.0 ms | 24.5 ms | 1.0 ms | 25.0 ms | 0 | 0 | 7.5 ms |
| 20 | basyx | 87 | -8.9 ms | -5.8 ms | 1.0 ms | -15.0 ms | 1.0 ms | 86 | 413 | 10.9 ms |
| 20 | adapter | 500 | 158.7 ms | 215.8 ms | 218.9 ms | 1.6 ms | 219.8 ms | 0 | 0 | 10.9 ms |
| 50 | basyx | 113 | -33.2 ms | -5.0 ms | 12.3 ms | -43.0 ms | 12.9 ms | 111 | 387 | 35.1 ms |
| 50 | adapter | 500 | 186.1 ms | 247.9 ms | 257.0 ms | 1.0 ms | 259.4 ms | 0 | 0 | 35.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 2.0 ms | 67.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 18.8% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.0% |
| **pipeline** | 1000 | 1.1 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 68.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 18.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.7% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 2.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 1.9 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 68.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 18.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 64% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 67.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 18.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.3% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 18.8 ms — the decomposition accounts for about 6% of the measured latency; the remaining 17.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 70.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 17.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 10.0% |
| **pipeline** | 500 | 1.1 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 158.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 157.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.5 ms | 71.3% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 1.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 16.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 9.6% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 3.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 186.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 185.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:51:57Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/49141 | 186 | 186 | 0/0 | 314 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/16471 | 318 | 318 | 0/0 | 182 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/9730 | 360 | 360 | 0/0 | 140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 493 | 0.1188% | 6/5050 | 399 | 392 | 0/0 | 101 | 0 | 7 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 406 | 0.1699% | 10/5886 | 391 | 297 | 0/0 | 109 | 0 | 94 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.1 ms | 4.5 ms | 0.0 ms | 5.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.7 ms | 2.3 ms | 4.8 ms | 0.0 ms | 6.5 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 1.2 ms | 4.1 ms | 0.0 ms | 5.7 ms | 0 | 0 | 3.9 ms |
| 1 | adapter | 500 | 0.9 ms | 2.4 ms | 4.1 ms | 0.0 ms | 5.7 ms | 0 | 0 | 3.9 ms |
| 2 | basyx | 314 | -1.1 ms | 0.5 ms | 1.0 ms | -6.3 ms | 3.0 ms | 284 | 186 | 4.1 ms |
| 2 | adapter | 500 | 1.0 ms | 2.6 ms | 3.5 ms | 0.0 ms | 5.8 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 182 | -2.1 ms | -0.6 ms | 0.0 ms | -6.2 ms | 6.8 ms | 179 | 318 | 5.2 ms |
| 5 | adapter | 500 | 1.8 ms | 3.5 ms | 4.4 ms | 0.0 ms | 10.5 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 140 | -4.7 ms | -1.6 ms | 0.9 ms | -11.1 ms | 1.0 ms | 137 | 360 | 7.5 ms |
| 10 | adapter | 500 | 27.3 ms | 41.3 ms | 43.4 ms | 0.9 ms | 45.2 ms | 0 | 0 | 7.5 ms |
| 20 | basyx | 101 | -9.9 ms | -3.3 ms | -1.6 ms | -14.8 ms | 1.6 ms | 100 | 399 | 11.8 ms |
| 20 | adapter | 500 | 161.5 ms | 202.6 ms | 204.9 ms | 1.1 ms | 205.4 ms | 0 | 0 | 11.8 ms |
| 50 | basyx | 109 | -29.7 ms | 8.0 ms | 16.0 ms | -48.9 ms | 16.5 ms | 98 | 391 | 32.0 ms |
| 50 | adapter | 500 | 194.5 ms | 241.4 ms | 250.3 ms | 1.6 ms | 252.6 ms | 0 | 0 | 32.0 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 1000 | 0.8 ms | 1.7 ms | 1.9 ms | 68.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 18.4% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 10.6% |
| **pipeline** | 1000 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.7 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 67.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.9% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 68.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.3% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 67.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 18.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 63% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.3 ms | 68.5% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 18.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.7% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 27.3 ms — the decomposition accounts for about 4% of the measured latency; the remaining 26.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.4 ms | 69.4% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.5 ms | 1.0% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 18.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.2% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 161.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 160.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.0 ms | 72.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 16.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.1% |
| **pipeline** | 500 | 0.9 ms | 2.7 ms | 4.2 ms | 100% |

Pipeline p50 0.9 ms of end-to-end p50 194.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 193.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-12T00:54:16Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/52326 | 176 | 176 | 0/0 | 324 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0063% | 1/15753 | 322 | 322 | 0/0 | 178 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0218% | 2/9180 | 364 | 364 | 0/0 | 136 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 455 | 0.1709% | 7/4095 | 409 | 364 | 0/0 | 91 | 0 | 45 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 328 | 0.2295% | 8/3486 | 416 | 244 | 0/0 | 84 | 0 | 172 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.1 ms | 3.9 ms | 0.0 ms | 6.4 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 0.8 ms | 2.4 ms | 4.3 ms | 0.0 ms | 6.4 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 3.7 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.8 ms | 2.4 ms | 4.6 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 324 | -1.5 ms | 0.0 ms | 1.0 ms | -7.6 ms | 2.8 ms | 306 | 176 | 4.2 ms |
| 2 | adapter | 500 | 0.9 ms | 2.4 ms | 4.3 ms | 0.0 ms | 7.6 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 178 | -2.0 ms | 0.0 ms | 1.2 ms | -6.2 ms | 1.7 ms | 169 | 322 | 5.2 ms |
| 5 | adapter | 500 | 1.9 ms | 3.7 ms | 4.1 ms | 0.0 ms | 6.8 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 136 | -4.7 ms | -1.0 ms | 1.2 ms | -9.0 ms | 5.6 ms | 131 | 364 | 7.4 ms |
| 10 | adapter | 500 | 21.3 ms | 36.3 ms | 38.5 ms | 1.1 ms | 40.6 ms | 0 | 0 | 7.4 ms |
| 20 | basyx | 91 | -8.7 ms | -0.5 ms | 29.1 ms | -14.8 ms | 29.1 ms | 87 | 409 | 10.2 ms |
| 20 | adapter | 500 | 157.9 ms | 189.2 ms | 190.1 ms | 1.6 ms | 190.8 ms | 0 | 0 | 10.2 ms |
| 50 | basyx | 84 | -47.1 ms | -1.0 ms | 15.3 ms | -60.0 ms | 15.3 ms | 80 | 416 | 36.2 ms |
| 50 | adapter | 500 | 191.6 ms | 276.4 ms | 284.6 ms | 3.5 ms | 288.6 ms | 0 | 0 | 36.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 68.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 18.6% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 10.7% |
| **pipeline** | 1000 | 1.1 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 2.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.9 ms | 68.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 18.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.5% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.8 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 68.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 2.1 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 18.5% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.7% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 63% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 68.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 18.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.2% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 21.3 ms — the decomposition accounts for about 6% of the measured latency; the remaining 20.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 69.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 17.9% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.3% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 157.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 156.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.5 ms | 71.2% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 17.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.6 ms | 9.6% |
| **pipeline** | 500 | 1.0 ms | 2.5 ms | 3.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 191.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 190.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

