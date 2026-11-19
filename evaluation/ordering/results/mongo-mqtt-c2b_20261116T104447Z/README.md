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

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:46:36Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/38226 | 223 | 223 | 0/0 | 277 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/15931 | 321 | 321 | 0/0 | 179 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0177% | 2/11325 | 349 | 349 | 0/0 | 151 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 491 | 0.0625% | 5/8001 | 373 | 364 | 0/0 | 127 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 429 | 0.5033% | 57/11325 | 349 | 278 | 0/0 | 151 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 2.5 ms | 6.1 ms | 8.3 ms | -1.5 ms | 12.7 ms | 3 | 0 | 4.6 ms |
| 1 | adapter | 1000 | 1.9 ms | 4.1 ms | 6.2 ms | -1.5 ms | 10.0 ms | 5 | 0 | 4.6 ms |
| 1 | basyx | 500 | 1.7 ms | 3.9 ms | 7.8 ms | -1.0 ms | 10.7 ms | 2 | 0 | 4.5 ms |
| 1 | adapter | 500 | 1.7 ms | 3.6 ms | 6.4 ms | 0.0 ms | 9.9 ms | 0 | 0 | 4.5 ms |
| 2 | basyx | 277 | 1.0 ms | 2.5 ms | 3.2 ms | -7.4 ms | 4.2 ms | 67 | 223 | 4.7 ms |
| 2 | adapter | 500 | 2.6 ms | 14.3 ms | 16.8 ms | 0.0 ms | 39.2 ms | 0 | 0 | 4.7 ms |
| 5 | basyx | 179 | -2.0 ms | 1.6 ms | 3.2 ms | -9.7 ms | 7.1 ms | 141 | 321 | 6.6 ms |
| 5 | adapter | 500 | 3.7 ms | 6.3 ms | 7.6 ms | 1.0 ms | 8.8 ms | 0 | 0 | 6.6 ms |
| 10 | basyx | 151 | -5.5 ms | 16.7 ms | 27.3 ms | -15.3 ms | 32.4 ms | 139 | 349 | 9.2 ms |
| 10 | adapter | 500 | 24.4 ms | 37.5 ms | 41.3 ms | 2.2 ms | 44.8 ms | 0 | 0 | 9.2 ms |
| 20 | basyx | 127 | -13.9 ms | 26.8 ms | 35.7 ms | -31.0 ms | 37.2 ms | 111 | 373 | 18.8 ms |
| 20 | adapter | 500 | 106.4 ms | 159.0 ms | 170.8 ms | 2.5 ms | 174.7 ms | 0 | 0 | 18.8 ms |
| 50 | basyx | 151 | -18.9 ms | 41.9 ms | 51.3 ms | -39.3 ms | 51.4 ms | 123 | 349 | 25.8 ms |
| 50 | adapter | 500 | 104.7 ms | 161.3 ms | 169.7 ms | 3.9 ms | 175.1 ms | 0 | 0 | 25.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.3 ms | 2.8% |
| reconstruct | 1000 | 1.2 ms | 2.3 ms | 3.6 ms | 73.9% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.1 ms | 0.3 ms | 0.4 ms | 7.6% |
| store | 1000 | 0.3 ms | 0.5 ms | 0.7 ms | 15.5% |
| **pipeline** | 1000 | 1.8 ms | 3.0 ms | 4.1 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 1.9 ms — the decomposition accounts for about 92% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.7% |
| reconstruct | 500 | 1.1 ms | 2.2 ms | 3.5 ms | 74.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.4 ms | 7.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.9 ms | 14.9% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 3.9 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.7% |
| reconstruct | 500 | 1.3 ms | 2.3 ms | 2.8 ms | 74.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 8.0% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 14.4% |
| **pipeline** | 500 | 1.7 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 2.6 ms — the decomposition accounts for about 67% of the measured latency; the remaining 0.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.5% |
| reconstruct | 500 | 1.6 ms | 2.8 ms | 3.5 ms | 74.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 9.3% |
| store | 500 | 0.3 ms | 0.5 ms | 0.9 ms | 14.0% |
| **pipeline** | 500 | 2.2 ms | 3.4 ms | 4.3 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 3.7 ms — the decomposition accounts for about 59% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.0% |
| reconstruct | 500 | 1.6 ms | 3.2 ms | 4.7 ms | 74.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.5 ms | 0.7% |
| publish | 500 | 0.1 ms | 0.6 ms | 1.1 ms | 8.4% |
| store | 500 | 0.3 ms | 0.7 ms | 1.2 ms | 14.4% |
| **pipeline** | 500 | 2.2 ms | 4.2 ms | 5.8 ms | 100% |

Pipeline p50 2.2 ms of end-to-end p50 24.4 ms — the decomposition accounts for about 9% of the measured latency; the remaining 22.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.4 ms | 2.1% |
| reconstruct | 500 | 1.5 ms | 3.4 ms | 5.7 ms | 72.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 1.6 ms | 1.4% |
| publish | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 8.7% |
| store | 500 | 0.3 ms | 1.0 ms | 2.6 ms | 15.3% |
| **pipeline** | 500 | 2.1 ms | 5.1 ms | 7.9 ms | 100% |

Pipeline p50 2.1 ms of end-to-end p50 106.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 104.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 1.8% |
| reconstruct | 500 | 1.3 ms | 3.1 ms | 4.4 ms | 72.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 1.3 ms | 1.1% |
| publish | 500 | 0.1 ms | 0.5 ms | 1.1 ms | 8.9% |
| store | 500 | 0.3 ms | 1.2 ms | 2.7 ms | 15.6% |
| **pipeline** | 500 | 1.9 ms | 4.6 ms | 7.6 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 104.7 ms — the decomposition accounts for about 2% of the measured latency; the remaining 102.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:49:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/39621 | 218 | 218 | 0/0 | 282 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/16110 | 320 | 320 | 0/0 | 180 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0313% | 3/9591 | 361 | 361 | 0/0 | 139 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 484 | 0.0727% | 6/8256 | 371 | 355 | 0/0 | 129 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 452 | 0.1877% | 18/9591 | 361 | 313 | 0/0 | 139 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.3 ms | 3.0 ms | 6.0 ms | -5.3 ms | 14.7 ms | 11 | 0 | 4.5 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.7 ms | 7.1 ms | -4.1 ms | 14.7 ms | 9 | 0 | 4.5 ms |
| 1 | basyx | 500 | 1.2 ms | 2.8 ms | 4.8 ms | -1.5 ms | 6.9 ms | 1 | 0 | 4.4 ms |
| 1 | adapter | 500 | 1.6 ms | 3.7 ms | 6.4 ms | 0.0 ms | 7.0 ms | 0 | 0 | 4.4 ms |
| 2 | basyx | 282 | 0.0 ms | 2.1 ms | 2.8 ms | -6.4 ms | 7.0 ms | 108 | 218 | 5.0 ms |
| 2 | adapter | 500 | 2.3 ms | 4.7 ms | 6.5 ms | -5.7 ms | 8.7 ms | 2 | 0 | 5.0 ms |
| 5 | basyx | 180 | -2.2 ms | 0.5 ms | 2.1 ms | -26.1 ms | 3.9 ms | 161 | 320 | 6.1 ms |
| 5 | adapter | 500 | 3.5 ms | 7.2 ms | 9.5 ms | -19.4 ms | 10.8 ms | 13 | 0 | 6.1 ms |
| 10 | basyx | 139 | -6.4 ms | -0.6 ms | 1.7 ms | -14.2 ms | 2.1 ms | 134 | 361 | 9.5 ms |
| 10 | adapter | 500 | 115.2 ms | 158.1 ms | 159.8 ms | 1.7 ms | 160.6 ms | 0 | 0 | 9.5 ms |
| 20 | basyx | 129 | -16.5 ms | -6.3 ms | -3.1 ms | -29.4 ms | -3.0 ms | 129 | 371 | 19.9 ms |
| 20 | adapter | 500 | 373.2 ms | 417.5 ms | 426.0 ms | 1.6 ms | 428.6 ms | 0 | 0 | 19.9 ms |
| 50 | basyx | 139 | -27.5 ms | 5.2 ms | 33.6 ms | -54.7 ms | 36.4 ms | 126 | 361 | 30.5 ms |
| 50 | adapter | 500 | 290.9 ms | 345.4 ms | 354.8 ms | -1.3 ms | 358.3 ms | 3 | 0 | 30.5 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.8% |
| reconstruct | 1000 | 1.1 ms | 2.0 ms | 3.3 ms | 74.7% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.1 ms | 0.2 ms | 0.3 ms | 7.2% |
| store | 1000 | 0.2 ms | 0.5 ms | 0.7 ms | 15.1% |
| **pipeline** | 1000 | 1.6 ms | 2.6 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.7% |
| reconstruct | 500 | 1.1 ms | 2.1 ms | 3.2 ms | 74.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 7.6% |
| store | 500 | 0.2 ms | 0.5 ms | 2.3 ms | 14.8% |
| **pipeline** | 500 | 1.6 ms | 2.8 ms | 4.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 99% of the measured latency; the remaining 0.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.5% |
| reconstruct | 500 | 1.3 ms | 2.4 ms | 2.9 ms | 74.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 7.8% |
| store | 500 | 0.3 ms | 0.5 ms | 0.7 ms | 14.5% |
| **pipeline** | 500 | 1.8 ms | 3.0 ms | 3.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 78% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.3% |
| reconstruct | 500 | 1.3 ms | 2.3 ms | 3.3 ms | 75.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 8.4% |
| store | 500 | 0.2 ms | 0.5 ms | 1.1 ms | 13.5% |
| **pipeline** | 500 | 1.7 ms | 3.0 ms | 4.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 3.5 ms — the decomposition accounts for about 51% of the measured latency; the remaining 1.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 1.3 ms | 2.6 ms | 3.0 ms | 75.6% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 8.6% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 13.8% |
| **pipeline** | 500 | 1.8 ms | 3.2 ms | 3.5 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 115.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 113.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 1.2 ms | 3.0 ms | 4.6 ms | 74.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 1.2 ms | 1.0% |
| publish | 500 | 0.1 ms | 0.4 ms | 1.2 ms | 8.1% |
| store | 500 | 0.2 ms | 0.7 ms | 1.7 ms | 14.4% |
| **pipeline** | 500 | 1.7 ms | 4.3 ms | 6.9 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 373.2 ms — the decomposition accounts for about 0% of the measured latency; the remaining 371.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 4.2 ms | 76.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.6 ms | 1.0% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.8 ms | 7.4% |
| store | 500 | 0.2 ms | 0.6 ms | 1.1 ms | 13.8% |
| **pipeline** | 500 | 1.4 ms | 3.3 ms | 4.9 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 290.9 ms — the decomposition accounts for about 0% of the measured latency; the remaining 289.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:51:29Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/37401 | 226 | 226 | 0/0 | 274 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0111% | 2/17955 | 310 | 310 | 0/0 | 190 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0159% | 2/12561 | 341 | 341 | 0/0 | 159 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 492 | 0.1147% | 7/6105 | 389 | 381 | 0/0 | 111 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 442 | 0.2388% | 30/12561 | 341 | 283 | 0/0 | 159 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.4 ms | 3.4 ms | 6.3 ms | -2.7 ms | 8.9 ms | 8 | 0 | 4.6 ms |
| 1 | adapter | 1000 | 1.7 ms | 4.2 ms | 6.4 ms | -2.2 ms | 11.1 ms | 6 | 0 | 4.6 ms |
| 1 | basyx | 500 | 1.0 ms | 2.6 ms | 4.1 ms | -0.9 ms | 5.6 ms | 3 | 0 | 4.4 ms |
| 1 | adapter | 500 | 1.6 ms | 3.2 ms | 5.1 ms | -0.9 ms | 5.9 ms | 2 | 0 | 4.4 ms |
| 2 | basyx | 274 | 0.0 ms | 1.1 ms | 2.8 ms | -6.0 ms | 3.6 ms | 127 | 226 | 4.7 ms |
| 2 | adapter | 500 | 2.1 ms | 4.0 ms | 5.8 ms | -0.9 ms | 7.2 ms | 2 | 0 | 4.7 ms |
| 5 | basyx | 190 | -2.6 ms | 0.5 ms | 1.8 ms | -10.4 ms | 2.0 ms | 177 | 310 | 6.8 ms |
| 5 | adapter | 500 | 3.6 ms | 6.8 ms | 8.7 ms | -2.9 ms | 11.4 ms | 7 | 0 | 6.8 ms |
| 10 | basyx | 159 | -6.7 ms | -2.1 ms | 3.9 ms | -14.8 ms | 5.9 ms | 155 | 341 | 10.6 ms |
| 10 | adapter | 500 | 140.1 ms | 185.3 ms | 189.4 ms | 2.7 ms | 193.5 ms | 0 | 0 | 10.6 ms |
| 20 | basyx | 111 | -12.7 ms | -8.0 ms | -4.5 ms | -20.0 ms | -3.1 ms | 111 | 389 | 15.6 ms |
| 20 | adapter | 500 | 272.8 ms | 342.0 ms | 344.7 ms | 2.0 ms | 346.9 ms | 0 | 0 | 15.6 ms |
| 50 | basyx | 159 | -88.0 ms | -30.5 ms | -13.7 ms | -109.0 ms | -9.9 ms | 159 | 341 | 90.2 ms |
| 50 | adapter | 500 | 285.3 ms | 404.3 ms | 419.9 ms | 3.2 ms | 422.2 ms | 0 | 0 | 90.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.8% |
| reconstruct | 1000 | 1.2 ms | 2.2 ms | 2.8 ms | 74.1% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 7.2% |
| store | 1000 | 0.2 ms | 0.5 ms | 1.3 ms | 15.8% |
| **pipeline** | 1000 | 1.7 ms | 2.8 ms | 3.8 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 1.7 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.8% |
| reconstruct | 500 | 1.1 ms | 1.9 ms | 3.0 ms | 75.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 7.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 14.1% |
| **pipeline** | 500 | 1.5 ms | 2.4 ms | 4.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 95% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.5% |
| reconstruct | 500 | 1.2 ms | 2.1 ms | 3.6 ms | 75.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 7.9% |
| store | 500 | 0.2 ms | 0.4 ms | 1.3 ms | 13.9% |
| **pipeline** | 500 | 1.6 ms | 2.7 ms | 4.1 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 76% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.4% |
| reconstruct | 500 | 1.4 ms | 2.6 ms | 3.6 ms | 74.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.4% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 8.6% |
| store | 500 | 0.2 ms | 0.6 ms | 1.2 ms | 14.5% |
| **pipeline** | 500 | 1.9 ms | 3.5 ms | 4.8 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 3.6 ms — the decomposition accounts for about 53% of the measured latency; the remaining 1.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.8% |
| reconstruct | 500 | 1.4 ms | 2.8 ms | 4.5 ms | 74.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.9 ms | 0.8% |
| publish | 500 | 0.1 ms | 0.6 ms | 1.0 ms | 9.1% |
| store | 500 | 0.2 ms | 0.6 ms | 1.6 ms | 14.3% |
| **pipeline** | 500 | 1.9 ms | 3.8 ms | 5.4 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 140.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 138.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.0 ms | 0.1 ms | 1.6% |
| reconstruct | 500 | 1.1 ms | 2.4 ms | 3.2 ms | 77.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.4 ms | 0.6% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 7.8% |
| store | 500 | 0.2 ms | 0.4 ms | 1.0 ms | 12.9% |
| **pipeline** | 500 | 1.5 ms | 3.0 ms | 4.2 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 272.8 ms — the decomposition accounts for about 1% of the measured latency; the remaining 271.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.5% |
| reconstruct | 500 | 1.0 ms | 2.3 ms | 3.6 ms | 76.8% |
| handoff | 500 | 0.0 ms | 0.0 ms | 1.1 ms | 0.9% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.7 ms | 7.0% |
| store | 500 | 0.2 ms | 0.5 ms | 1.8 ms | 13.7% |
| **pipeline** | 500 | 1.3 ms | 3.3 ms | 5.0 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 285.3 ms — the decomposition accounts for about 0% of the measured latency; the remaining 284.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:53:53Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/39621 | 218 | 218 | 0/0 | 282 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/15051 | 326 | 326 | 0/0 | 174 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0283% | 3/10585 | 354 | 354 | 0/0 | 146 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 492 | 0.1683% | 15/8911 | 366 | 358 | 0/0 | 134 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 456 | 0.5751% | 66/11476 | 348 | 304 | 0/0 | 152 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.4 ms | 3.3 ms | 5.7 ms | -2.3 ms | 8.6 ms | 7 | 0 | 4.6 ms |
| 1 | adapter | 1000 | 2.0 ms | 3.9 ms | 5.6 ms | -1.6 ms | 10.6 ms | 2 | 0 | 4.6 ms |
| 1 | basyx | 500 | 1.1 ms | 2.5 ms | 4.0 ms | -1.6 ms | 4.5 ms | 2 | 0 | 4.4 ms |
| 1 | adapter | 500 | 1.6 ms | 3.5 ms | 4.5 ms | -1.3 ms | 6.0 ms | 2 | 0 | 4.4 ms |
| 2 | basyx | 282 | -0.5 ms | 1.9 ms | 3.7 ms | -5.5 ms | 5.9 ms | 146 | 218 | 5.2 ms |
| 2 | adapter | 500 | 2.3 ms | 4.8 ms | 6.3 ms | -1.2 ms | 7.8 ms | 3 | 0 | 5.2 ms |
| 5 | basyx | 174 | -2.3 ms | 0.0 ms | 1.3 ms | -15.0 ms | 1.3 ms | 161 | 326 | 6.2 ms |
| 5 | adapter | 500 | 3.3 ms | 5.3 ms | 6.4 ms | 0.0 ms | 8.2 ms | 0 | 0 | 6.2 ms |
| 10 | basyx | 146 | -5.6 ms | -2.3 ms | 0.0 ms | -13.0 ms | 1.5 ms | 144 | 354 | 8.7 ms |
| 10 | adapter | 500 | 99.3 ms | 135.0 ms | 138.2 ms | 1.6 ms | 140.2 ms | 0 | 0 | 8.7 ms |
| 20 | basyx | 134 | -14.5 ms | -7.0 ms | -0.5 ms | -27.7 ms | 0.0 ms | 133 | 366 | 16.7 ms |
| 20 | adapter | 500 | 254.1 ms | 346.2 ms | 354.9 ms | 2.0 ms | 356.3 ms | 0 | 0 | 16.7 ms |
| 50 | basyx | 152 | -74.5 ms | -30.7 ms | -15.0 ms | -121.0 ms | -11.5 ms | 152 | 348 | 76.8 ms |
| 50 | adapter | 500 | 313.5 ms | 448.7 ms | 460.1 ms | 3.9 ms | 462.8 ms | 0 | 0 | 76.8 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.8% |
| reconstruct | 1000 | 1.3 ms | 2.3 ms | 3.5 ms | 74.6% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 1000 | 0.1 ms | 0.3 ms | 0.5 ms | 7.7% |
| store | 1000 | 0.2 ms | 0.5 ms | 0.9 ms | 14.8% |
| **pipeline** | 1000 | 1.8 ms | 3.0 ms | 4.2 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 90% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.9% |
| reconstruct | 500 | 1.1 ms | 2.0 ms | 2.8 ms | 74.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 8.2% |
| store | 500 | 0.2 ms | 0.4 ms | 1.2 ms | 14.2% |
| **pipeline** | 500 | 1.5 ms | 2.7 ms | 4.0 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 96% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.3 ms | 2.6% |
| reconstruct | 500 | 1.4 ms | 2.5 ms | 4.2 ms | 75.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 7.7% |
| store | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 14.4% |
| **pipeline** | 500 | 1.9 ms | 3.2 ms | 4.8 ms | 100% |

Pipeline p50 1.9 ms of end-to-end p50 2.3 ms — the decomposition accounts for about 83% of the measured latency; the remaining 0.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.3% |
| reconstruct | 500 | 1.3 ms | 2.2 ms | 2.7 ms | 75.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.6 ms | 8.0% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 13.7% |
| **pipeline** | 500 | 1.7 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 3.3 ms — the decomposition accounts for about 52% of the measured latency; the remaining 1.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.7% |
| reconstruct | 500 | 1.1 ms | 2.4 ms | 2.9 ms | 76.4% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.1% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 8.5% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 13.3% |
| **pipeline** | 500 | 1.5 ms | 2.9 ms | 3.5 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 99.3 ms — the decomposition accounts for about 2% of the measured latency; the remaining 97.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.6% |
| reconstruct | 500 | 1.0 ms | 2.5 ms | 4.2 ms | 77.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 1.4 ms | 1.1% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 7.2% |
| store | 500 | 0.2 ms | 0.6 ms | 2.0 ms | 13.0% |
| **pipeline** | 500 | 1.4 ms | 3.3 ms | 5.2 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 254.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 252.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 1.0 ms | 2.6 ms | 3.9 ms | 76.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.8 ms | 0.8% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.6 ms | 7.2% |
| store | 500 | 0.2 ms | 0.6 ms | 1.6 ms | 14.0% |
| **pipeline** | 500 | 1.4 ms | 3.8 ms | 5.1 ms | 100% |

Pipeline p50 1.4 ms of end-to-end p50 313.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 312.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-mqtt-c2b (mqtt)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-11-16T10:56:17Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/0 | 1000 | 0 |
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/0 | 500 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 2 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/38226 | 223 | 223 | 0/0 | 277 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 5 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0000% | 0/17578 | 312 | 312 | 0/0 | 188 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 500 | 0.0203% | 2/9870 | 359 | 359 | 0/0 | 141 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 20 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 483 | 0.1397% | 9/6441 | 386 | 369 | 0/0 | 114 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 50 | basyx | `sm-repository/sm-repo/submodels/dXJuOnN5bnRoZXRpYzp3cml0ZXBhdGg6c3VibW9kZWw6MDAwMDAwOjAw/submodelElements/OrderingProbe/updated` | 500 | 459 | 0.2205% | 27/12246 | 343 | 302 | 0/0 | 157 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.1 ms | 2.1 ms | 4.1 ms | -0.9 ms | 6.1 ms | 4 | 0 | 4.3 ms |
| 1 | adapter | 1000 | 1.6 ms | 3.3 ms | 4.6 ms | -0.9 ms | 7.1 ms | 1 | 0 | 4.3 ms |
| 1 | basyx | 500 | 1.5 ms | 3.1 ms | 5.1 ms | -0.9 ms | 7.1 ms | 2 | 0 | 4.6 ms |
| 1 | adapter | 500 | 2.0 ms | 4.0 ms | 5.5 ms | -0.9 ms | 8.8 ms | 1 | 0 | 4.6 ms |
| 2 | basyx | 277 | 0.0 ms | 1.1 ms | 1.5 ms | -6.1 ms | 3.0 ms | 136 | 223 | 4.7 ms |
| 2 | adapter | 500 | 2.1 ms | 3.8 ms | 4.7 ms | -0.6 ms | 6.7 ms | 1 | 0 | 4.7 ms |
| 5 | basyx | 188 | -2.6 ms | 0.5 ms | 1.6 ms | -16.3 ms | 1.8 ms | 169 | 312 | 6.4 ms |
| 5 | adapter | 500 | 3.2 ms | 5.5 ms | 6.4 ms | 0.0 ms | 7.9 ms | 0 | 0 | 6.4 ms |
| 10 | basyx | 141 | -6.2 ms | -2.8 ms | 0.0 ms | -15.7 ms | 1.0 ms | 139 | 359 | 9.0 ms |
| 10 | adapter | 500 | 94.9 ms | 121.4 ms | 125.8 ms | 1.0 ms | 127.7 ms | 0 | 0 | 9.0 ms |
| 20 | basyx | 114 | -12.7 ms | -6.8 ms | -1.1 ms | -25.1 ms | 1.0 ms | 113 | 386 | 15.3 ms |
| 20 | adapter | 500 | 232.6 ms | 330.7 ms | 338.8 ms | 1.6 ms | 340.6 ms | 0 | 0 | 15.3 ms |
| 50 | basyx | 157 | -59.8 ms | -20.6 ms | -12.4 ms | -79.2 ms | -11.3 ms | 157 | 343 | 62.1 ms |
| 50 | adapter | 500 | 295.0 ms | 401.7 ms | 414.4 ms | 3.5 ms | 417.5 ms | 0 | 0 | 62.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.0 ms | 0.1 ms | 0.2 ms | 2.8% |
| reconstruct | 1000 | 1.1 ms | 2.0 ms | 3.2 ms | 75.5% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.3% |
| publish | 1000 | 0.1 ms | 0.2 ms | 0.4 ms | 8.0% |
| store | 1000 | 0.2 ms | 0.4 ms | 0.6 ms | 13.5% |
| **pipeline** | 1000 | 1.5 ms | 2.5 ms | 3.9 ms | 100% |

Pipeline p50 1.5 ms of end-to-end p50 1.6 ms — the decomposition accounts for about 94% of the measured latency; the remaining 0.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 3.0% |
| reconstruct | 500 | 1.3 ms | 2.5 ms | 3.1 ms | 74.7% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.4 ms | 7.6% |
| store | 500 | 0.2 ms | 0.5 ms | 0.7 ms | 14.6% |
| **pipeline** | 500 | 1.8 ms | 3.1 ms | 3.9 ms | 100% |

Pipeline p50 1.8 ms of end-to-end p50 2.0 ms — the decomposition accounts for about 91% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=2. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.5% |
| reconstruct | 500 | 1.1 ms | 2.0 ms | 2.4 ms | 75.1% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.5 ms | 7.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 14.4% |
| **pipeline** | 500 | 1.6 ms | 2.5 ms | 3.3 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 2.1 ms — the decomposition accounts for about 76% of the measured latency; the remaining 0.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=5. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 2.2% |
| reconstruct | 500 | 1.2 ms | 2.2 ms | 2.7 ms | 75.5% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.2% |
| publish | 500 | 0.1 ms | 0.4 ms | 0.7 ms | 8.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.7 ms | 13.5% |
| **pipeline** | 500 | 1.7 ms | 2.7 ms | 3.2 ms | 100% |

Pipeline p50 1.7 ms of end-to-end p50 3.2 ms — the decomposition accounts for about 52% of the measured latency; the remaining 1.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.2 ms | 1.7% |
| reconstruct | 500 | 1.2 ms | 2.4 ms | 3.2 ms | 74.9% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.2 ms | 0.5% |
| publish | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 9.0% |
| store | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 13.8% |
| **pipeline** | 500 | 1.6 ms | 3.1 ms | 4.2 ms | 100% |

Pipeline p50 1.6 ms of end-to-end p50 94.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 93.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=20. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 1.0 ms | 2.1 ms | 2.9 ms | 77.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 1.4 ms | 1.1% |
| publish | 500 | 0.1 ms | 0.3 ms | 0.7 ms | 7.7% |
| store | 500 | 0.2 ms | 0.4 ms | 1.5 ms | 12.5% |
| **pipeline** | 500 | 1.3 ms | 2.9 ms | 5.4 ms | 100% |

Pipeline p50 1.3 ms of end-to-end p50 232.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 231.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=50. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.0 ms | 0.1 ms | 0.1 ms | 1.5% |
| reconstruct | 500 | 0.9 ms | 1.9 ms | 2.9 ms | 77.0% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.9 ms | 1.2% |
| publish | 500 | 0.1 ms | 0.2 ms | 0.5 ms | 6.7% |
| store | 500 | 0.1 ms | 0.5 ms | 1.9 ms | 13.6% |
| **pipeline** | 500 | 1.2 ms | 2.9 ms | 4.6 ms | 100% |

Pipeline p50 1.2 ms of end-to-end p50 295.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 293.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

