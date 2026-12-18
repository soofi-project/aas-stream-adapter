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

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:18:54Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/54615 | 169 | 169 | 0/0 | 331 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0034% | 1/29161 | 258 | 258 | 0/0 | 242 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0107% | 3/27966 | 263 | 263 | 0/0 | 237 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 450 | 0.0450% | 8/17766 | 311 | 261 | 0/0 | 189 | 0 | 50 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 483 | 0.4508% | 125/27730 | 264 | 247 | 0/0 | 236 | 0 | 17 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.3 ms | 2.8 ms | 3.9 ms | -5.6 ms | 12.1 ms | 2 | 0 | 1.5 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.1 ms | 2.6 ms | -5.7 ms | 3.1 ms | 2 | 0 | 1.5 ms |
| 1 | basyx | 500 | 0.9 ms | 1.3 ms | 1.7 ms | -2.4 ms | 6.8 ms | 1 | 0 | 1.5 ms |
| 1 | adapter | 500 | 1.1 ms | 2.1 ms | 2.7 ms | -2.2 ms | 4.8 ms | 1 | 0 | 1.5 ms |
| 2 | basyx | 331 | 0.6 ms | 1.2 ms | 1.5 ms | -1.2 ms | 1.7 ms | 58 | 169 | 1.6 ms |
| 2 | adapter | 500 | 1.4 ms | 2.6 ms | 3.2 ms | 0.3 ms | 3.8 ms | 0 | 0 | 1.6 ms |
| 5 | basyx | 242 | -0.1 ms | 1.0 ms | 1.2 ms | -1.9 ms | 5.5 ms | 144 | 258 | 2.0 ms |
| 5 | adapter | 500 | 66.1 ms | 82.3 ms | 88.1 ms | 1.4 ms | 89.7 ms | 0 | 0 | 2.0 ms |
| 10 | basyx | 237 | -6.4 ms | 0.1 ms | 1.3 ms | -15.4 ms | 28.5 ms | 225 | 263 | 8.2 ms |
| 10 | adapter | 500 | 167.2 ms | 236.6 ms | 246.2 ms | 0.9 ms | 249.5 ms | 0 | 0 | 8.2 ms |
| 20 | basyx | 189 | -17.7 ms | 0.8 ms | 38.5 ms | -41.1 ms | 70.9 ms | 178 | 311 | 18.9 ms |
| 20 | adapter | 500 | 167.0 ms | 239.8 ms | 251.1 ms | 1.8 ms | 253.5 ms | 0 | 0 | 18.9 ms |
| 50 | basyx | 236 | -17.9 ms | 36.9 ms | 41.0 ms | -34.3 ms | 43.6 ms | 208 | 264 | 23.8 ms |
| 50 | adapter | 500 | 135.9 ms | 213.6 ms | 218.8 ms | 0.4 ms | 220.5 ms | 0 | 0 | 23.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 80.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 11.4% |
| store | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.3% |
| **pipeline** | 1000 | 1.1 ms | 2.0 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 81.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 11.1% |
| store | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.2% |
| **pipeline** | 500 | 1.1 ms | 2.0 ms | 2.3 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.1 ms | 80.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 11.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 6.7% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.5 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 81% of the measured latency; the remaining 0.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.3 ms | 80.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.9 ms | 11.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 6.3% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 2.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 66.1 ms — the decomposition accounts for about 2% of the measured latency; the remaining 65.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.5 ms | 79.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.1 ms | 12.3% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 6.5% |
| **pipeline** | 500 | 1.1 ms | 2.4 ms | 3.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 167.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 166.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.7 ms | 2.2 ms | 80.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 11.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.6 ms | 6.0% |
| **pipeline** | 500 | 1.0 ms | 2.1 ms | 2.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 167.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 166.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 79.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.7% |
| publish | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 12.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 7.0% |
| **pipeline** | 500 | 1.0 ms | 2.1 ms | 2.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 135.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 134.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:21:07Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/44850 | 200 | 200 | 0/0 | 300 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0038% | 1/26335 | 270 | 270 | 0/0 | 230 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/17391 | 313 | 313 | 0/0 | 187 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0531% | 11/20706 | 296 | 296 | 0/0 | 204 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 445 | 0.3016% | 76/25200 | 275 | 220 | 0/0 | 225 | 0 | 55 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.7 ms | 1.2 ms | 1.4 ms | 0.3 ms | 8.1 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.2 ms | 2.4 ms | 2.8 ms | 0.8 ms | 3.7 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 0.7 ms | 1.2 ms | 1.4 ms | 0.1 ms | 5.9 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.2 ms | 2.4 ms | 2.9 ms | 0.8 ms | 3.0 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 300 | 0.1 ms | 0.8 ms | 1.2 ms | -1.4 ms | 1.5 ms | 98 | 200 | 1.6 ms |
| 2 | adapter | 500 | 4.1 ms | 7.4 ms | 9.2 ms | 0.8 ms | 9.9 ms | 0 | 0 | 1.6 ms |
| 5 | basyx | 230 | -0.9 ms | 0.0 ms | 1.3 ms | -3.0 ms | 1.8 ms | 218 | 270 | 2.4 ms |
| 5 | adapter | 500 | 143.8 ms | 217.8 ms | 221.2 ms | 2.4 ms | 222.3 ms | 0 | 0 | 2.4 ms |
| 10 | basyx | 187 | -40.0 ms | -6.3 ms | -2.1 ms | -58.0 ms | -2.1 ms | 187 | 313 | 40.4 ms |
| 10 | adapter | 500 | 191.6 ms | 306.9 ms | 318.0 ms | 2.2 ms | 321.1 ms | 0 | 0 | 40.4 ms |
| 20 | basyx | 204 | -47.6 ms | -4.1 ms | -0.2 ms | -77.5 ms | 0.5 ms | 202 | 296 | 56.1 ms |
| 20 | adapter | 500 | 166.1 ms | 297.2 ms | 309.2 ms | 1.6 ms | 311.6 ms | 0 | 0 | 56.1 ms |
| 50 | basyx | 225 | -35.2 ms | 11.5 ms | 20.3 ms | -74.1 ms | 23.9 ms | 213 | 275 | 38.4 ms |
| 50 | adapter | 500 | 165.2 ms | 284.3 ms | 294.5 ms | 1.7 ms | 296.9 ms | 0 | 0 | 38.4 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.9 ms | 2.3 ms | 81.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 10.9% |
| store | 1000 | 0.1 ms | 0.1 ms | 0.2 ms | 6.1% |
| **pipeline** | 1000 | 1.1 ms | 2.3 ms | 2.7 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.2 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 81.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.6% |
| store | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 6.1% |
| **pipeline** | 500 | 1.2 ms | 2.3 ms | 2.8 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.2 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.3 ms | 80.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.9 ms | 11.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 6.7% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 4.1 ms — the decomposition accounts for about 29% of the measured latency; the remaining 2.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 80.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 11.7% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 6.2% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 3.1 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 143.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 142.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.2 ms | 81.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.3 ms | 0.5% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.9 ms | 11.3% |
| store | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.8% |
| **pipeline** | 500 | 1.0 ms | 2.0 ms | 3.0 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 191.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 190.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 2.0 ms | 82.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 11.0% |
| store | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 5.5% |
| **pipeline** | 500 | 1.0 ms | 2.0 ms | 2.7 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 166.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 165.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 81.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.5% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 11.4% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 5.9% |
| **pipeline** | 500 | 1.0 ms | 2.1 ms | 2.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 165.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 164.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:23:19Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/52650 | 175 | 175 | 0/0 | 325 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/26106 | 271 | 271 | 0/0 | 229 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0248% | 4/16110 | 320 | 320 | 0/0 | 180 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0138% | 3/21736 | 291 | 291 | 0/0 | 209 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 497 | 0.0433% | 11/25425 | 274 | 271 | 0/0 | 226 | 0 | 3 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 0.7 ms | 1.1 ms | 0.1 ms | 2.7 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.2 ms | 2.6 ms | 0.6 ms | 3.0 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 0.5 ms | 0.8 ms | 1.1 ms | 0.2 ms | 2.5 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.2 ms | 2.4 ms | 3.0 ms | 0.8 ms | 3.5 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 325 | 0.1 ms | 0.6 ms | 0.8 ms | -2.0 ms | 1.8 ms | 131 | 175 | 1.6 ms |
| 2 | adapter | 500 | 43.1 ms | 57.0 ms | 57.8 ms | 1.4 ms | 58.2 ms | 0 | 0 | 1.6 ms |
| 5 | basyx | 229 | -1.3 ms | -0.0 ms | 0.7 ms | -3.6 ms | 1.5 ms | 218 | 271 | 2.9 ms |
| 5 | adapter | 500 | 157.3 ms | 251.9 ms | 258.5 ms | 1.0 ms | 259.5 ms | 0 | 0 | 2.9 ms |
| 10 | basyx | 180 | -40.5 ms | -7.5 ms | -2.6 ms | -63.9 ms | -2.5 ms | 180 | 320 | 41.7 ms |
| 10 | adapter | 500 | 190.8 ms | 330.8 ms | 342.5 ms | 1.5 ms | 345.2 ms | 0 | 0 | 41.7 ms |
| 20 | basyx | 209 | -72.3 ms | -15.3 ms | -5.3 ms | -92.7 ms | -4.7 ms | 209 | 291 | 72.5 ms |
| 20 | adapter | 500 | 182.3 ms | 310.3 ms | 323.3 ms | 2.1 ms | 326.2 ms | 0 | 0 | 72.5 ms |
| 50 | basyx | 226 | -68.7 ms | -14.3 ms | -8.5 ms | -103.4 ms | -6.7 ms | 226 | 274 | 75.7 ms |
| 50 | adapter | 500 | 215.8 ms | 346.1 ms | 359.1 ms | -0.8 ms | 361.4 ms | 1 | 0 | 75.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 82.3% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 10.2% |
| store | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 5.8% |
| **pipeline** | 1000 | 1.1 ms | 2.2 ms | 2.6 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.2 ms | 82.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.6 ms | 9.9% |
| store | 500 | 0.1 ms | 0.1 ms | 0.5 ms | 5.9% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 2.9 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.2 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.4 ms | 80.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.0 ms | 11.7% |
| store | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 6.9% |
| **pipeline** | 500 | 1.2 ms | 2.6 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 43.1 ms — the decomposition accounts for about 3% of the measured latency; the remaining 41.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.1 ms | 81.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 11.2% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 5.7% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 3.0 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 157.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 156.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.7 ms | 2.4 ms | 81.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 11.1% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 6.3% |
| **pipeline** | 500 | 1.1 ms | 2.3 ms | 3.0 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 190.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 189.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 2.0 ms | 83.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.7 ms | 10.7% |
| store | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 5.0% |
| **pipeline** | 500 | 1.0 ms | 1.9 ms | 2.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 182.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 181.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 2.0 ms | 81.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 11.1% |
| store | 500 | 0.1 ms | 0.1 ms | 0.4 ms | 6.1% |
| **pipeline** | 500 | 1.0 ms | 1.9 ms | 2.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 215.8 ms — the decomposition accounts for about 0% of the measured latency; the remaining 214.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:25:31Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/55278 | 167 | 167 | 0/0 | 333 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0036% | 1/27966 | 263 | 263 | 0/0 | 237 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0110% | 2/18145 | 309 | 309 | 0/0 | 191 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 499 | 0.0246% | 4/16290 | 319 | 318 | 0/0 | 181 | 0 | 1 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 496 | 0.0545% | 13/23871 | 281 | 277 | 0/0 | 219 | 0 | 4 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 0.7 ms | 1.3 ms | -0.6 ms | 2.6 ms | 2 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.4 ms | 2.8 ms | 3.2 ms | 0.8 ms | 3.6 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 0.4 ms | 0.7 ms | 0.9 ms | 0.1 ms | 1.0 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.2 ms | 2.6 ms | 3.0 ms | 0.7 ms | 3.5 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 333 | 0.1 ms | 0.7 ms | 1.1 ms | -1.3 ms | 1.7 ms | 131 | 167 | 1.6 ms |
| 2 | adapter | 500 | 23.4 ms | 49.0 ms | 51.5 ms | 1.3 ms | 53.9 ms | 0 | 0 | 1.6 ms |
| 5 | basyx | 237 | -2.2 ms | -0.4 ms | 0.4 ms | -5.0 ms | 0.6 ms | 233 | 263 | 3.6 ms |
| 5 | adapter | 500 | 179.6 ms | 255.2 ms | 262.7 ms | 2.7 ms | 263.4 ms | 0 | 0 | 3.6 ms |
| 10 | basyx | 191 | -44.3 ms | -6.6 ms | 0.5 ms | -59.8 ms | 0.7 ms | 187 | 309 | 45.3 ms |
| 10 | adapter | 500 | 172.0 ms | 274.8 ms | 283.9 ms | 0.1 ms | 287.6 ms | 0 | 0 | 45.3 ms |
| 20 | basyx | 181 | -83.7 ms | -13.0 ms | -1.4 ms | -105.1 ms | -1.3 ms | 181 | 319 | 85.0 ms |
| 20 | adapter | 500 | 157.8 ms | 288.1 ms | 301.2 ms | 1.2 ms | 303.1 ms | 0 | 0 | 85.0 ms |
| 50 | basyx | 219 | -85.7 ms | -10.9 ms | -7.8 ms | -124.2 ms | -5.9 ms | 219 | 281 | 83.7 ms |
| 50 | adapter | 500 | 210.9 ms | 321.1 ms | 333.1 ms | 4.0 ms | 338.5 ms | 0 | 0 | 83.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.1 ms | 1.9% |
| reconstruct | 1000 | 1.0 ms | 2.3 ms | 2.5 ms | 81.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.1 ms | 0.3 ms | 0.7 ms | 10.3% |
| store | 1000 | 0.1 ms | 0.2 ms | 0.5 ms | 6.2% |
| **pipeline** | 1000 | 1.3 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 1.4 ms — the decomposition accounts for about 93% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 1.0 ms | 2.0 ms | 2.5 ms | 82.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 9.8% |
| store | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 5.8% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.1 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 1.2 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.3% |
| reconstruct | 500 | 0.9 ms | 2.0 ms | 2.4 ms | 80.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.8 ms | 11.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 6.5% |
| **pipeline** | 500 | 1.2 ms | 2.5 ms | 3.0 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 23.4 ms — the decomposition accounts for about 5% of the measured latency; the remaining 22.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.8 ms | 1.8 ms | 2.1 ms | 82.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.6 ms | 11.0% |
| store | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.4% |
| **pipeline** | 500 | 1.0 ms | 2.1 ms | 2.8 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 179.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 178.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.3 ms | 2.0 ms | 82.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 10.9% |
| store | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 5.5% |
| **pipeline** | 500 | 1.0 ms | 1.9 ms | 2.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 172.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 171.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 2.0 ms | 82.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.9 ms | 10.9% |
| store | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.6% |
| **pipeline** | 500 | 1.0 ms | 1.9 ms | 2.7 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 157.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 156.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.5 ms | 2.2 ms | 82.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.3 ms | 1.1 ms | 11.4% |
| store | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 5.1% |
| **pipeline** | 500 | 1.0 ms | 2.1 ms | 3.3 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 210.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 209.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T13:27:42Z.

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
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/54285 | 170 | 170 | 0/0 | 330 | 0 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/30628 | 252 | 252 | 0/0 | 248 | 0 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0000% | 0/14535 | 329 | 329 | 0/0 | 171 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 500 | 0.0065% | 1/15400 | 324 | 324 | 0/0 | 176 | 0 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDA5OjAw/submodelElements/OrderingProbe/value/updated` | 500 | 480 | 0.0555% | 13/23436 | 283 | 263 | 0/0 | 217 | 0 | 20 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 | — |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 0.5 ms | 0.7 ms | 1.1 ms | 0.0 ms | 2.2 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 1000 | 1.1 ms | 2.2 ms | 2.6 ms | 0.6 ms | 3.1 ms | 0 | 0 | 1.4 ms |
| 1 | basyx | 500 | 0.5 ms | 0.8 ms | 1.3 ms | 0.2 ms | 1.8 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 1.1 ms | 2.2 ms | 2.6 ms | 0.8 ms | 3.4 ms | 0 | 0 | 1.4 ms |
| 2 | basyx | 330 | 0.1 ms | 0.6 ms | 1.0 ms | -1.1 ms | 1.6 ms | 129 | 170 | 1.5 ms |
| 2 | adapter | 500 | 18.6 ms | 35.1 ms | 37.7 ms | 0.9 ms | 38.6 ms | 0 | 0 | 1.5 ms |
| 5 | basyx | 248 | -1.6 ms | -0.3 ms | 0.4 ms | -3.6 ms | 0.8 ms | 245 | 252 | 3.0 ms |
| 5 | adapter | 500 | 144.0 ms | 222.4 ms | 231.4 ms | 1.6 ms | 232.5 ms | 0 | 0 | 3.0 ms |
| 10 | basyx | 171 | -51.6 ms | -6.4 ms | -4.2 ms | -70.8 ms | -4.0 ms | 171 | 329 | 52.7 ms |
| 10 | adapter | 500 | 184.9 ms | 303.4 ms | 318.6 ms | 2.0 ms | 322.3 ms | 0 | 0 | 52.7 ms |
| 20 | basyx | 176 | -74.1 ms | -9.5 ms | -5.7 ms | -100.6 ms | -3.3 ms | 176 | 324 | 74.0 ms |
| 20 | adapter | 500 | 169.7 ms | 298.3 ms | 315.7 ms | 1.6 ms | 317.0 ms | 0 | 0 | 74.0 ms |
| 50 | basyx | 217 | -119.0 ms | -21.0 ms | -18.8 ms | -155.3 ms | -7.2 ms | 217 | 283 | 123.5 ms |
| 50 | adapter | 500 | 153.9 ms | 315.7 ms | 329.3 ms | -0.4 ms | 332.5 ms | 1 | 0 | 123.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 1000 | 0.9 ms | 1.8 ms | 2.1 ms | 82.4% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 10.3% |
| store | 1000 | 0.1 ms | 0.1 ms | 0.3 ms | 5.8% |
| **pipeline** | 1000 | 1.1 ms | 2.2 ms | 2.6 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.4% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.0 ms | 82.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 10.0% |
| store | 500 | 0.1 ms | 0.1 ms | 0.2 ms | 5.7% |
| **pipeline** | 500 | 1.1 ms | 2.1 ms | 2.4 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 1.1 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.2% |
| reconstruct | 500 | 0.9 ms | 1.8 ms | 2.2 ms | 81.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 11.5% |
| store | 500 | 0.1 ms | 0.2 ms | 0.3 ms | 6.1% |
| **pipeline** | 500 | 1.1 ms | 2.2 ms | 2.8 ms | 100% |

Pipeline p50 1.1 ms of end-to-end p50 18.6 ms — the decomposition accounts for about 6% of the measured latency; the remaining 17.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.1 ms | 82.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 10.9% |
| store | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 5.8% |
| **pipeline** | 500 | 1.0 ms | 2.0 ms | 2.5 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 144.0 ms — the decomposition accounts for about 1% of the measured latency; the remaining 142.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.6 ms | 2.0 ms | 81.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.7 ms | 11.0% |
| store | 500 | 0.1 ms | 0.1 ms | 0.3 ms | 5.7% |
| **pipeline** | 500 | 1.0 ms | 2.1 ms | 2.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 184.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 183.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 1.0% |
| reconstruct | 500 | 0.8 ms | 1.5 ms | 2.0 ms | 82.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.6 ms | 10.7% |
| store | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 5.0% |
| **pipeline** | 500 | 1.0 ms | 1.9 ms | 2.5 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 169.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 168.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.1% |
| reconstruct | 500 | 0.9 ms | 1.4 ms | 2.2 ms | 82.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.6 ms | 10.8% |
| store | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 5.2% |
| **pipeline** | 500 | 1.0 ms | 1.9 ms | 2.6 ms | 100% |

Pipeline p50 1.0 ms of end-to-end p50 153.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 152.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

