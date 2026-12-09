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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T18:04:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/36585 | 229 | 229 | 0/0 | 271 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/16290 | 319 | 319 | 0/0 | 181 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0104% | 1/9591 | 361 | 361 | 0/0 | 139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 483 | 0.0900% | 6/6670 | 384 | 367 | 0/0 | 116 | 0 | 17 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 442 | 0.4040% | 54/13366 | 336 | 278 | 0/0 | 164 | 0 | 58 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.2 ms | 4.0 ms | 6.9 ms | 0.0 ms | 13.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.4 ms | 6.5 ms | 0.0 ms | 8.2 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 1.0 ms | 1.8 ms | 5.5 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 1.1 ms | 2.3 ms | 5.5 ms | 0.0 ms | 9.4 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 271 | 0.5 ms | 1.6 ms | 3.2 ms | -5.7 ms | 6.0 ms | 82 | 229 | 4.4 ms |
| 2 | adapter | 500 | 1.3 ms | 2.9 ms | 5.1 ms | 0.0 ms | 6.9 ms | 0 | 0 | 4.4 ms |
| 5 | basyx | 181 | -2.1 ms | 0.5 ms | 1.4 ms | -19.8 ms | 2.6 ms | 164 | 319 | 5.4 ms |
| 5 | adapter | 500 | 1.8 ms | 4.0 ms | 5.3 ms | -17.5 ms | 6.3 ms | 15 | 0 | 5.4 ms |
| 10 | basyx | 139 | -4.9 ms | 4.7 ms | 33.3 ms | -12.8 ms | 33.5 ms | 124 | 361 | 7.8 ms |
| 10 | adapter | 500 | 8.6 ms | 16.8 ms | 18.9 ms | 0.5 ms | 19.4 ms | 0 | 0 | 7.8 ms |
| 20 | basyx | 116 | -9.9 ms | 0.0 ms | 35.3 ms | -18.1 ms | 35.8 ms | 110 | 384 | 12.2 ms |
| 20 | adapter | 500 | 47.5 ms | 80.0 ms | 90.3 ms | 1.7 ms | 94.0 ms | 0 | 0 | 12.2 ms |
| 50 | basyx | 164 | -15.1 ms | 49.4 ms | 61.7 ms | -27.0 ms | 62.8 ms | 146 | 336 | 17.6 ms |
| 50 | adapter | 500 | 31.0 ms | 68.4 ms | 76.7 ms | 1.5 ms | 79.8 ms | 0 | 0 | 17.6 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.4% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 1.9 ms | 65.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.5 ms | 20.4% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.9% |
| **pipeline** | 1000 | 1.2 ms | 2.1 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.3% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 1.8 ms | 66.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 19.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 12.0% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.3 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 65.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 19.9% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 12.5% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.3 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.2 ms | 66.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 19.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 11.9% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 69% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.7 ms | 66.0% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.9 ms | 1.6% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.1 ms | 19.4% |
| store | 500 | 0.2 ms | 0.3 ms | 0.6 ms | 11.3% |
| **pipeline** | 500 | 1.4 ms | 3.0 ms | 4.0 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 8.6 ms — the decomposition accounts for about 16% of the measured latency; the remaining 7.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 2.2 ms | 3.4 ms | 68.0% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.7 ms | 1.4% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.4 ms | 18.8% |
| store | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 10.4% |
| **pipeline** | 500 | 1.3 ms | 3.2 ms | 4.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 47.5 ms — the decomposition accounts for about 3% of the measured latency; the remaining 46.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.9 ms | 69.6% |
| handoff | 500 | 0.0 ms | 0.1 ms | 1.5 ms | 1.4% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.7 ms | 18.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 9.6% |
| **pipeline** | 500 | 1.1 ms | 3.4 ms | 4.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 31.0 ms — the decomposition accounts for about 4% of the measured latency; the remaining 29.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T18:06:26Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/43071 | 206 | 206 | 0/0 | 294 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/20301 | 298 | 298 | 0/0 | 202 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0104% | 1/9591 | 361 | 361 | 0/0 | 139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 481 | 0.0582% | 3/5151 | 398 | 379 | 0/0 | 102 | 0 | 19 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 450 | 0.2735% | 17/6216 | 388 | 338 | 0/0 | 112 | 0 | 50 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.8 ms | 2.1 ms | 5.1 ms | -2.1 ms | 6.6 ms | 7 | 0 | 3.9 ms |
| 1 | adapter | 1000 | 0.9 ms | 2.6 ms | 5.4 ms | -1.1 ms | 7.9 ms | 3 | 0 | 3.9 ms |
| 1 | basyx | 500 | 0.5 ms | 1.2 ms | 4.3 ms | 0.0 ms | 7.5 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.9 ms | 2.3 ms | 3.7 ms | 0.0 ms | 7.5 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 294 | -1.0 ms | 0.5 ms | 1.0 ms | -5.7 ms | 1.6 ms | 222 | 206 | 4.2 ms |
| 2 | adapter | 500 | 1.0 ms | 3.1 ms | 4.5 ms | -0.5 ms | 8.1 ms | 1 | 0 | 4.2 ms |
| 5 | basyx | 202 | -2.1 ms | 0.0 ms | 0.7 ms | -6.9 ms | 1.0 ms | 190 | 298 | 5.3 ms |
| 5 | adapter | 500 | 1.8 ms | 3.9 ms | 5.2 ms | -1.0 ms | 6.1 ms | 2 | 0 | 5.3 ms |
| 10 | basyx | 139 | -5.5 ms | -2.5 ms | -1.1 ms | -18.9 ms | -0.5 ms | 139 | 361 | 7.9 ms |
| 10 | adapter | 500 | 17.3 ms | 30.9 ms | 32.5 ms | -8.2 ms | 35.4 ms | 12 | 0 | 7.9 ms |
| 20 | basyx | 102 | -10.1 ms | -4.1 ms | -2.1 ms | -16.3 ms | 1.3 ms | 101 | 398 | 12.6 ms |
| 20 | adapter | 500 | 168.4 ms | 196.1 ms | 204.6 ms | 1.0 ms | 205.6 ms | 0 | 0 | 12.6 ms |
| 50 | basyx | 112 | -23.1 ms | 37.6 ms | 49.6 ms | -47.1 ms | 50.5 ms | 96 | 388 | 25.4 ms |
| 50 | adapter | 500 | 158.8 ms | 211.8 ms | 221.7 ms | 1.6 ms | 225.4 ms | 0 | 0 | 25.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 1000 | 0.7 ms | 1.7 ms | 1.9 ms | 67.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 19.2% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.2% |
| **pipeline** | 1000 | 1.1 ms | 2.1 ms | 2.5 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.3% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 1.9 ms | 67.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.4 ms | 18.8% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.2% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.9 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 2.2% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.8 ms | 67.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 18.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.5% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 3.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.1 ms | 67.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 18.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.6% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.8 ms — the decomposition accounts for about 64% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.9 ms | 65.8% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 1.4 ms | 19.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 11.6% |
| **pipeline** | 500 | 1.4 ms | 3.1 ms | 4.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 17.3 ms — the decomposition accounts for about 8% of the measured latency; the remaining 16.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.5 ms | 69.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.0 ms | 18.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.9% |
| **pipeline** | 500 | 1.2 ms | 2.7 ms | 3.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 168.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 167.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.2 ms | 69.5% |
| handoff | 500 | 0.0 ms | 0.3 ms | 1.0 ms | 1.8% |
| publish | 500 | 0.2 ms | 0.8 ms | 1.9 ms | 17.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 9.7% |
| **pipeline** | 500 | 1.0 ms | 3.0 ms | 5.3 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 158.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 157.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T18:08:46Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/44551 | 201 | 201 | 0/0 | 299 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/17955 | 310 | 310 | 0/0 | 190 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0456% | 4/8778 | 367 | 367 | 0/0 | 133 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 485 | 0.0287% | 1/3486 | 416 | 401 | 0/0 | 84 | 0 | 15 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 429 | 0.1473% | 7/4753 | 402 | 331 | 0/0 | 98 | 0 | 71 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.2 ms | 4.5 ms | -1.9 ms | 7.5 ms | 6 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 2.5 ms | 4.7 ms | -1.7 ms | 7.5 ms | 3 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 1.0 ms | 2.9 ms | 0.0 ms | 5.2 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 0.5 ms | 2.3 ms | 3.2 ms | 0.0 ms | 5.2 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 299 | -1.1 ms | 0.5 ms | 1.1 ms | -5.0 ms | 1.6 ms | 242 | 201 | 4.2 ms |
| 2 | adapter | 500 | 1.0 ms | 2.7 ms | 3.3 ms | 0.0 ms | 5.6 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 190 | -2.5 ms | -0.7 ms | 0.5 ms | -13.6 ms | 0.9 ms | 186 | 310 | 5.2 ms |
| 5 | adapter | 500 | 1.7 ms | 3.4 ms | 3.9 ms | 0.0 ms | 4.6 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 133 | -5.0 ms | -2.1 ms | -1.0 ms | -9.2 ms | 1.2 ms | 132 | 367 | 7.3 ms |
| 10 | adapter | 500 | 22.5 ms | 32.4 ms | 33.5 ms | 1.0 ms | 34.8 ms | 0 | 0 | 7.3 ms |
| 20 | basyx | 84 | -10.0 ms | -6.5 ms | -0.9 ms | -14.3 ms | -0.9 ms | 84 | 416 | 11.6 ms |
| 20 | adapter | 500 | 157.2 ms | 220.9 ms | 223.6 ms | 0.5 ms | 224.2 ms | 0 | 0 | 11.6 ms |
| 50 | basyx | 98 | -55.0 ms | -8.6 ms | 0.0 ms | -74.2 ms | 0.0 ms | 97 | 402 | 56.5 ms |
| 50 | adapter | 500 | 180.3 ms | 262.2 ms | 266.1 ms | 1.1 ms | 267.5 ms | 0 | 0 | 56.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 1000 | 0.7 ms | 1.6 ms | 1.9 ms | 68.0% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 18.5% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.3% |
| **pipeline** | 1000 | 1.1 ms | 2.1 ms | 3.0 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 68.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 18.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.7% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 68.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 18.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.6% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 68.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 18.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.6% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 2.6 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.1 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.8 ms | 18.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.4% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 22.5 ms — the decomposition accounts for about 5% of the measured latency; the remaining 21.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.4 ms | 70.1% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 17.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 9.7% |
| **pipeline** | 500 | 1.1 ms | 2.5 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 157.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 156.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.3 ms | 71.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 17.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 9.4% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 3.5 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 180.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 179.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T18:11:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/43365 | 205 | 205 | 0/0 | 295 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/19306 | 303 | 303 | 0/0 | 197 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0507% | 5/9870 | 359 | 359 | 0/0 | 141 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 476 | 0.0749% | 3/4005 | 410 | 386 | 0/0 | 90 | 0 | 24 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 393 | 0.1204% | 4/3321 | 418 | 311 | 0/0 | 82 | 0 | 107 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.1 ms | 4.3 ms | -0.5 ms | 10.7 ms | 1 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 0.5 ms | 2.3 ms | 4.8 ms | 0.0 ms | 11.4 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 1.7 ms | 0.0 ms | 3.9 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 2.3 ms | 3.4 ms | 0.0 ms | 4.1 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 295 | -1.0 ms | 0.5 ms | 1.1 ms | -6.5 ms | 1.5 ms | 216 | 205 | 4.1 ms |
| 2 | adapter | 500 | 1.1 ms | 3.0 ms | 3.9 ms | -1.3 ms | 5.4 ms | 2 | 0 | 4.1 ms |
| 5 | basyx | 197 | -2.2 ms | -0.7 ms | 0.0 ms | -6.8 ms | 0.0 ms | 191 | 303 | 5.3 ms |
| 5 | adapter | 500 | 1.9 ms | 4.0 ms | 5.4 ms | -0.5 ms | 6.1 ms | 2 | 0 | 5.3 ms |
| 10 | basyx | 141 | -4.8 ms | -2.1 ms | 0.5 ms | -10.4 ms | 1.0 ms | 138 | 359 | 7.5 ms |
| 10 | adapter | 500 | 16.8 ms | 32.3 ms | 33.9 ms | 0.6 ms | 34.6 ms | 0 | 0 | 7.5 ms |
| 20 | basyx | 90 | -9.1 ms | -5.7 ms | 1.6 ms | -14.4 ms | 1.6 ms | 89 | 410 | 11.1 ms |
| 20 | adapter | 500 | 175.6 ms | 229.1 ms | 231.4 ms | 1.0 ms | 233.0 ms | 0 | 0 | 11.1 ms |
| 50 | basyx | 82 | -34.4 ms | 2.1 ms | 5.3 ms | -46.9 ms | 5.3 ms | 77 | 418 | 37.5 ms |
| 50 | adapter | 500 | 191.6 ms | 247.8 ms | 257.7 ms | 0.0 ms | 260.1 ms | 0 | 0 | 37.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 1000 | 0.7 ms | 1.7 ms | 2.0 ms | 68.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 18.3% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 10.7% |
| **pipeline** | 1000 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 1.9 ms | 68.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 18.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.7% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.2 ms | 68.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 18.0% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 11.4% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.1 ms | 68.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 17.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.4% |
| **pipeline** | 500 | 1.1 ms | 2.4 ms | 3.7 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 61% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 1.3% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.3 ms | 18.9% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 10.6% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.2 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 16.8 ms — the decomposition accounts for about 7% of the measured latency; the remaining 15.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.4 ms | 69.0% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.6 ms | 1.3% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 18.6% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 9.7% |
| **pipeline** | 500 | 1.1 ms | 2.6 ms | 3.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 175.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 174.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 2.6 ms | 70.6% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.9 ms | 1.7% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.9 ms | 17.2% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.2% |
| **pipeline** | 500 | 1.0 ms | 2.9 ms | 4.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 191.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 190.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-07T18:13:24Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 | — |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected | Rejected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/43365 | 205 | 205 | 0/0 | 295 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/17578 | 312 | 312 | 0/0 | 188 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0411% | 4/9730 | 360 | 360 | 0/0 | 140 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 474 | 0.1045% | 4/3828 | 412 | 386 | 0/0 | 88 | 0 | 26 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/updated` | 500 | 429 | 0.0825% | 4/4851 | 401 | 330 | 0/0 | 99 | 0 | 71 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 1.5 ms | 3.7 ms | -8.6 ms | 6.7 ms | 5 | 0 | 3.8 ms |
| 1 | adapter | 1000 | 0.5 ms | 2.4 ms | 4.7 ms | -3.0 ms | 6.2 ms | 7 | 0 | 3.8 ms |
| 1 | basyx | 500 | 0.5 ms | 1.1 ms | 3.6 ms | 0.0 ms | 6.7 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 500 | 0.5 ms | 2.3 ms | 3.6 ms | 0.0 ms | 6.7 ms | 0 | 0 | 3.7 ms |
| 2 | basyx | 295 | -0.7 ms | 0.5 ms | 1.6 ms | -5.3 ms | 5.2 ms | 199 | 205 | 4.3 ms |
| 2 | adapter | 500 | 1.0 ms | 3.2 ms | 3.9 ms | 0.0 ms | 6.3 ms | 0 | 0 | 4.3 ms |
| 5 | basyx | 188 | -2.0 ms | 0.0 ms | 0.5 ms | -7.1 ms | 5.4 ms | 176 | 312 | 5.3 ms |
| 5 | adapter | 500 | 2.0 ms | 4.3 ms | 5.8 ms | -0.5 ms | 7.3 ms | 1 | 0 | 5.3 ms |
| 10 | basyx | 140 | -5.1 ms | -2.1 ms | 0.0 ms | -9.7 ms | 0.5 ms | 138 | 360 | 7.5 ms |
| 10 | adapter | 500 | 39.1 ms | 53.5 ms | 54.8 ms | 1.0 ms | 55.3 ms | 0 | 0 | 7.5 ms |
| 20 | basyx | 88 | -9.5 ms | -4.8 ms | 2.3 ms | -14.9 ms | 2.3 ms | 87 | 412 | 11.7 ms |
| 20 | adapter | 500 | 172.3 ms | 229.4 ms | 233.0 ms | 1.1 ms | 234.6 ms | 0 | 0 | 11.7 ms |
| 50 | basyx | 99 | -43.5 ms | -16.3 ms | 1.6 ms | -52.1 ms | 1.6 ms | 98 | 401 | 41.9 ms |
| 50 | adapter | 500 | 200.0 ms | 274.5 ms | 280.4 ms | -1.1 ms | 282.3 ms | 2 | 0 | 41.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 1000 | 0.8 ms | 1.6 ms | 2.0 ms | 69.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.3 ms | 0.5 ms | 18.1% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 10.6% |
| **pipeline** | 1000 | 1.1 ms | 2.1 ms | 2.5 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 1.9 ms | 69.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 18.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.6% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 0.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.7 ms | 1.7 ms | 2.0 ms | 68.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 18.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 11.1% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 2.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 0.7 ms | 1.9 ms | 2.5 ms | 68.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 18.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.1 ms | 2.4 ms | 3.2 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 57% of the measured latency; the remaining 0.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.5 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 0.9% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.0 ms | 18.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.2% |
| **pipeline** | 500 | 1.2 ms | 2.7 ms | 3.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 39.1 ms — the decomposition accounts for about 3% of the measured latency; the remaining 37.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.7 ms | 1.8 ms | 3.1 ms | 67.7% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.7 ms | 1.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 18.5% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 10.8% |
| **pipeline** | 500 | 1.1 ms | 2.8 ms | 4.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 172.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 171.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.7 ms | 1.6 ms | 3.2 ms | 71.5% |
| handoff | 500 | 0.0 ms | 0.2 ms | 0.8 ms | 1.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.4 ms | 16.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 8.9% |
| **pipeline** | 500 | 1.0 ms | 2.9 ms | 4.3 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 200.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 199.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

