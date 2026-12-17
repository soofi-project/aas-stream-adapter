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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:44:45Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/43956 | 203 | 203 | 0/0 | 297 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14028 | 332 | 332 | 0/0 | 168 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0363% | 4/11026 | 351 | 351 | 0/0 | 149 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 495 | 0.0549% | 3/5460 | 395 | 390 | 0/0 | 105 | 0 | 5 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 453 | 0.2165% | 19/8778 | 367 | 320 | 0/0 | 133 | 0 | 47 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.6 ms | 4.7 ms | 7.4 ms | 0.0 ms | 10.5 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 1.2 ms | 3.6 ms | 7.2 ms | 0.0 ms | 9.8 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 1.1 ms | 1.7 ms | 6.0 ms | 0.0 ms | 7.6 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.1 ms | 2.3 ms | 6.0 ms | 0.0 ms | 8.0 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 297 | 0.0 ms | 1.2 ms | 2.6 ms | -7.2 ms | 6.2 ms | 136 | 203 | 4.2 ms |
| 2 | adapter | 500 | 1.1 ms | 3.1 ms | 7.2 ms | 0.0 ms | 14.9 ms | 0 | 0 | 4.2 ms |
| 5 | basyx | 168 | -2.5 ms | 0.5 ms | 5.1 ms | -8.7 ms | 8.1 ms | 153 | 332 | 6.3 ms |
| 5 | adapter | 500 | 1.6 ms | 3.7 ms | 5.1 ms | 0.0 ms | 8.8 ms | 0 | 0 | 6.3 ms |
| 10 | basyx | 149 | -5.0 ms | -1.6 ms | -0.5 ms | -29.3 ms | 0.0 ms | 148 | 351 | 7.7 ms |
| 10 | adapter | 500 | 38.4 ms | 53.9 ms | 55.4 ms | -18.7 ms | 57.3 ms | 28 | 0 | 7.7 ms |
| 20 | basyx | 105 | -10.9 ms | 21.8 ms | 29.7 ms | -19.9 ms | 30.0 ms | 98 | 395 | 13.6 ms |
| 20 | adapter | 500 | 109.8 ms | 137.6 ms | 141.8 ms | 1.0 ms | 144.2 ms | 0 | 0 | 13.6 ms |
| 50 | basyx | 133 | -19.0 ms | 23.3 ms | 66.5 ms | -32.7 ms | 66.7 ms | 121 | 367 | 23.4 ms |
| 50 | adapter | 500 | 94.5 ms | 124.0 ms | 129.9 ms | 2.2 ms | 133.4 ms | 0 | 0 | 23.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.3% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.0 ms | 66.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.3 ms | 0.4 ms | 0.6 ms | 19.7% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 11.1% |
| **pipeline** | 1000 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.2 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 67.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 18.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 11.3% |
| **pipeline** | 500 | 1.3 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 67.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.3 ms | 0.4 ms | 0.6 ms | 19.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.6% |
| **pipeline** | 500 | 1.3 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 2.0 ms | 2.2 ms | 68.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 18.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 79% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.5 ms | 68.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.3 ms | 0.7 ms | 0.9 ms | 18.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.5% |
| **pipeline** | 500 | 1.4 ms | 2.6 ms | 3.3 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 38.4 ms — the decomposition accounts for about 4% of the measured latency; the remaining 37.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.8 ms | 71.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.6 ms | 1.0 ms | 17.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.3% |
| **pipeline** | 500 | 1.3 ms | 2.7 ms | 3.8 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 109.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 108.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 2.2 ms | 3.1 ms | 72.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.7 ms | 1.1 ms | 16.9% |
| store | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 9.0% |
| **pipeline** | 500 | 1.2 ms | 3.4 ms | 4.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 94.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 93.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:47:07Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/40186 | 216 | 216 | 0/0 | 284 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14196 | 331 | 331 | 0/0 | 169 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0447% | 5/11175 | 350 | 350 | 0/0 | 150 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 495 | 0.1282% | 7/5460 | 395 | 390 | 0/0 | 105 | 0 | 5 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 463 | 0.3661% | 24/6555 | 385 | 348 | 0/0 | 115 | 0 | 37 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.9 ms | 1.7 ms | 4.8 ms | 0.0 ms | 8.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.0 ms | 2.6 ms | 5.2 ms | 0.0 ms | 8.4 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.9 ms | 1.9 ms | 4.9 ms | -1.9 ms | 11.7 ms | 1 | 0 | 3.8 ms |
| 1 | adapter | 500 | 1.0 ms | 2.7 ms | 5.6 ms | 0.0 ms | 12.3 ms | 0 | 0 | 3.8 ms |
| 2 | basyx | 284 | -0.6 ms | 0.5 ms | 1.1 ms | -6.7 ms | 2.1 ms | 193 | 216 | 4.1 ms |
| 2 | adapter | 500 | 1.1 ms | 3.4 ms | 5.0 ms | 0.0 ms | 6.3 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 169 | -2.2 ms | 0.0 ms | 1.0 ms | -6.3 ms | 5.6 ms | 160 | 331 | 5.2 ms |
| 5 | adapter | 500 | 1.9 ms | 3.5 ms | 3.9 ms | 0.0 ms | 5.6 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 150 | -5.4 ms | -2.4 ms | 0.0 ms | -8.9 ms | 0.5 ms | 148 | 350 | 7.7 ms |
| 10 | adapter | 500 | 46.1 ms | 64.7 ms | 66.0 ms | 1.0 ms | 67.5 ms | 0 | 0 | 7.7 ms |
| 20 | basyx | 105 | -15.4 ms | -5.5 ms | -1.1 ms | -20.6 ms | 0.8 ms | 104 | 395 | 17.1 ms |
| 20 | adapter | 500 | 173.7 ms | 226.0 ms | 231.0 ms | 1.6 ms | 232.1 ms | 0 | 0 | 17.1 ms |
| 50 | basyx | 115 | -58.3 ms | -20.1 ms | -14.0 ms | -86.8 ms | -7.6 ms | 115 | 385 | 58.5 ms |
| 50 | adapter | 500 | 171.6 ms | 256.3 ms | 264.3 ms | -0.5 ms | 265.7 ms | 1 | 0 | 58.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.1 ms | 69.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.9% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 10.4% |
| **pipeline** | 1000 | 1.2 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 69.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 17.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.2% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 68.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 17.8% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 11.1% |
| **pipeline** | 500 | 1.3 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 69.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 17.1% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 67% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 70.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 17.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.4% |
| **pipeline** | 500 | 1.3 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 46.1 ms — the decomposition accounts for about 3% of the measured latency; the remaining 44.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.3 ms | 72.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 16.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.3% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 173.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 172.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 3.6 ms | 74.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.0 ms | 15.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 8.1% |
| **pipeline** | 500 | 1.0 ms | 2.6 ms | 5.3 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 171.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 170.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:49:27Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/45753 | 197 | 197 | 0/0 | 303 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14535 | 329 | 329 | 0/0 | 171 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0417% | 4/9591 | 361 | 361 | 0/0 | 139 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 486 | 0.0935% | 4/4278 | 407 | 393 | 0/0 | 93 | 0 | 14 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 353 | 0.2523% | 7/2775 | 425 | 278 | 0/0 | 75 | 0 | 147 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 3.0 ms | 5.1 ms | 0.0 ms | 6.4 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.0 ms | 3.2 ms | 5.4 ms | 0.0 ms | 6.9 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.9 ms | 5.1 ms | 0.0 ms | 7.3 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.0 ms | 3.3 ms | 5.1 ms | 0.0 ms | 7.8 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 303 | -1.1 ms | 0.0 ms | 0.5 ms | -5.2 ms | 0.7 ms | 274 | 197 | 4.1 ms |
| 2 | adapter | 500 | 1.1 ms | 3.0 ms | 4.9 ms | 0.0 ms | 6.8 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 171 | -2.2 ms | -1.1 ms | 0.5 ms | -5.7 ms | 0.6 ms | 167 | 329 | 5.2 ms |
| 5 | adapter | 500 | 1.9 ms | 3.4 ms | 4.0 ms | 0.0 ms | 4.3 ms | 0 | 0 | 5.2 ms |
| 10 | basyx | 139 | -5.3 ms | -1.2 ms | 0.6 ms | -8.9 ms | 1.4 ms | 133 | 361 | 7.7 ms |
| 10 | adapter | 500 | 44.2 ms | 70.0 ms | 71.0 ms | 0.0 ms | 71.8 ms | 0 | 0 | 7.7 ms |
| 20 | basyx | 93 | -16.0 ms | -6.9 ms | -0.5 ms | -22.0 ms | -0.5 ms | 93 | 407 | 17.7 ms |
| 20 | adapter | 500 | 171.3 ms | 231.8 ms | 236.5 ms | 1.6 ms | 237.6 ms | 0 | 0 | 17.7 ms |
| 50 | basyx | 75 | -70.8 ms | -29.4 ms | -28.4 ms | -101.1 ms | -28.4 ms | 75 | 425 | 76.9 ms |
| 50 | adapter | 500 | 159.5 ms | 265.1 ms | 276.3 ms | 2.1 ms | 280.4 ms | 0 | 0 | 76.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 70.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.3% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 10.1% |
| **pipeline** | 1000 | 1.2 ms | 2.3 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.0 ms | 70.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 17.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.0% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.0 ms | 70.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 16.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.8% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 70.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 17.4% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.6% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 71.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 16.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.0% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 44.2 ms — the decomposition accounts for about 3% of the measured latency; the remaining 43.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.3 ms | 72.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 16.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 9.1% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 171.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 170.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 3.2 ms | 73.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 15.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 8.8% |
| **pipeline** | 500 | 1.1 ms | 2.5 ms | 4.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 159.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 158.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:51:46Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/43071 | 206 | 206 | 0/0 | 294 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/16836 | 316 | 316 | 0/0 | 184 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/9045 | 365 | 365 | 0/0 | 135 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 492 | 0.0210% | 1/4753 | 402 | 394 | 0/0 | 98 | 0 | 8 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 366 | 0.2462% | 9/3655 | 414 | 280 | 0/0 | 86 | 0 | 134 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 3.3 ms | 5.7 ms | 0.0 ms | 8.1 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 1000 | 1.0 ms | 3.8 ms | 5.9 ms | 0.0 ms | 8.6 ms | 0 | 0 | 3.6 ms |
| 1 | basyx | 500 | 0.5 ms | 1.6 ms | 4.4 ms | 0.0 ms | 9.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.0 ms | 2.7 ms | 4.9 ms | 0.0 ms | 10.8 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 294 | -1.0 ms | 0.5 ms | 0.5 ms | -4.8 ms | 2.7 ms | 226 | 206 | 4.1 ms |
| 2 | adapter | 500 | 1.1 ms | 2.9 ms | 3.8 ms | 0.0 ms | 6.6 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 184 | -2.4 ms | -1.0 ms | 0.5 ms | -5.7 ms | 1.0 ms | 180 | 316 | 5.3 ms |
| 5 | adapter | 500 | 1.9 ms | 3.5 ms | 4.0 ms | 0.0 ms | 5.7 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 135 | -5.3 ms | -2.6 ms | -1.0 ms | -12.3 ms | 0.6 ms | 134 | 365 | 8.1 ms |
| 10 | adapter | 500 | 37.4 ms | 54.4 ms | 56.4 ms | 1.0 ms | 57.6 ms | 0 | 0 | 8.1 ms |
| 20 | basyx | 98 | -15.0 ms | -2.6 ms | 1.0 ms | -21.1 ms | 1.0 ms | 95 | 402 | 17.5 ms |
| 20 | adapter | 500 | 163.1 ms | 227.5 ms | 230.1 ms | 1.0 ms | 230.9 ms | 0 | 0 | 17.5 ms |
| 50 | basyx | 86 | -55.9 ms | -23.3 ms | 0.5 ms | -88.2 ms | 0.5 ms | 85 | 414 | 57.2 ms |
| 50 | adapter | 500 | 162.4 ms | 252.1 ms | 262.2 ms | 0.5 ms | 265.8 ms | 0 | 0 | 57.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 2.2% |
| reconstruct | 1000 | 0.8 ms | 1.9 ms | 2.1 ms | 70.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.4 ms | 17.0% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 10.3% |
| **pipeline** | 1000 | 1.2 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.1 ms | 71.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.4 ms | 16.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.0% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 70.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 16.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.2% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.9% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 70.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 17.0% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 10.4% |
| **pipeline** | 500 | 1.3 ms | 2.5 ms | 2.9 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 71.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.3% |
| publish | 500 | 0.2 ms | 0.6 ms | 0.9 ms | 17.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.5% |
| **pipeline** | 500 | 1.2 ms | 2.7 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 37.4 ms — the decomposition accounts for about 3% of the measured latency; the remaining 36.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.7 ms | 72.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.6% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 15.8% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 9.4% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 3.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 163.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 161.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.7 ms | 73.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 15.3% |
| store | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 9.1% |
| **pipeline** | 500 | 1.1 ms | 2.6 ms | 3.7 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 162.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 161.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T02:54:06Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/43956 | 203 | 203 | 0/0 | 297 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14878 | 327 | 327 | 0/0 | 173 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0098% | 1/10153 | 357 | 357 | 0/0 | 143 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 478 | 0.0749% | 3/4005 | 410 | 388 | 0/0 | 90 | 0 | 22 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 363 | 0.2645% | 9/3403 | 417 | 280 | 0/0 | 83 | 0 | 137 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 3.0 ms | 5.1 ms | 0.0 ms | 8.3 ms | 0 | 0 | 3.7 ms |
| 1 | adapter | 1000 | 1.0 ms | 3.2 ms | 5.6 ms | 0.0 ms | 8.8 ms | 0 | 0 | 3.7 ms |
| 1 | basyx | 500 | 0.5 ms | 2.9 ms | 5.1 ms | 0.0 ms | 6.7 ms | 0 | 0 | 3.6 ms |
| 1 | adapter | 500 | 1.0 ms | 3.2 ms | 5.8 ms | 0.0 ms | 8.1 ms | 0 | 0 | 3.6 ms |
| 2 | basyx | 297 | -1.1 ms | 0.5 ms | 0.8 ms | -5.4 ms | 2.5 ms | 253 | 203 | 4.1 ms |
| 2 | adapter | 500 | 1.1 ms | 2.9 ms | 4.1 ms | 0.0 ms | 6.5 ms | 0 | 0 | 4.1 ms |
| 5 | basyx | 173 | -2.3 ms | -1.1 ms | 1.0 ms | -8.6 ms | 1.1 ms | 168 | 327 | 5.3 ms |
| 5 | adapter | 500 | 1.9 ms | 3.5 ms | 3.8 ms | 0.0 ms | 5.5 ms | 0 | 0 | 5.3 ms |
| 10 | basyx | 143 | -5.2 ms | -2.7 ms | -1.4 ms | -9.0 ms | -1.0 ms | 143 | 357 | 7.4 ms |
| 10 | adapter | 500 | 52.0 ms | 75.0 ms | 76.2 ms | 1.0 ms | 76.7 ms | 0 | 0 | 7.4 ms |
| 20 | basyx | 90 | -17.8 ms | -12.0 ms | -6.3 ms | -24.8 ms | -6.3 ms | 90 | 410 | 19.0 ms |
| 20 | adapter | 500 | 168.8 ms | 224.6 ms | 232.8 ms | 1.0 ms | 234.0 ms | 0 | 0 | 19.0 ms |
| 50 | basyx | 83 | -70.3 ms | -15.5 ms | 2.6 ms | -95.5 ms | 2.6 ms | 82 | 417 | 62.1 ms |
| 50 | adapter | 500 | 166.0 ms | 250.5 ms | 262.1 ms | 1.7 ms | 265.7 ms | 0 | 0 | 62.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 1000 | 0.8 ms | 1.8 ms | 2.0 ms | 70.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.2 ms | 0.4 ms | 0.5 ms | 17.1% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 10.1% |
| **pipeline** | 1000 | 1.2 ms | 2.3 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 2.0% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.0 ms | 70.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.3 ms | 0.5 ms | 17.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.5% |
| **pipeline** | 500 | 1.2 ms | 2.2 ms | 2.4 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.0 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.9% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.0 ms | 70.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 16.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.4% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.5 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.8% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 2.2 ms | 71.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 16.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 10.3% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.7 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 65% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.3 ms | 71.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 16.6% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.8% |
| **pipeline** | 500 | 1.2 ms | 2.4 ms | 2.9 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 52.0 ms — the decomposition accounts for about 2% of the measured latency; the remaining 50.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.6 ms | 73.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 15.8% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 9.0% |
| **pipeline** | 500 | 1.1 ms | 2.4 ms | 3.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 168.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 167.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.8 ms | 1.9 ms | 3.0 ms | 73.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.8% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 15.5% |
| store | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 8.5% |
| **pipeline** | 500 | 1.1 ms | 2.6 ms | 4.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 166.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 164.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

