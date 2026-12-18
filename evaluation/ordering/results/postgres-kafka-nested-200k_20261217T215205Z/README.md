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

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:52:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 732.7 ms | 1161.0 ms | 1182.9 ms | 12.4 ms | 1190.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 363.0 ms | 612.3 ms | 624.0 ms | 7.5 ms | 625.2 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 456.3 ms | 724.1 ms | 731.9 ms | 4.3 ms | 732.7 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.3 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 2.1 ms | 2.8 ms | 2.0% |
| outbox_commit | 1000 | 62.6 ms | 131.2 ms | 143.7 ms | 63.7% |
| drain | 1000 | 22.4 ms | 54.0 ms | 68.6 ms | 32.5% |
| publish | 1000 | 0.3 ms | 0.8 ms | 1.4 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.5% |
| **pipeline** | 1000 | 93.0 ms | 140.4 ms | 150.7 ms | 100% |

Pipeline p50 93.0 ms of end-to-end p50 732.7 ms — the decomposition accounts for about 13% of the measured latency; the remaining 639.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.3 ms | 1.0% |
| reconstruct | 500 | 1.4 ms | 2.0 ms | 2.7 ms | 2.5% |
| outbox_commit | 500 | 58.2 ms | 122.9 ms | 131.8 ms | 68.0% |
| drain | 500 | 15.8 ms | 29.8 ms | 32.3 ms | 27.5% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.4% |
| **pipeline** | 500 | 77.1 ms | 129.6 ms | 136.8 ms | 100% |

Pipeline p50 77.1 ms of end-to-end p50 363.0 ms — the decomposition accounts for about 21% of the measured latency; the remaining 285.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 1.0 ms | 1.3 ms | 1.4% |
| reconstruct | 500 | 1.5 ms | 2.3 ms | 2.8 ms | 3.5% |
| outbox_commit | 500 | 58.9 ms | 129.8 ms | 140.0 ms | 66.8% |
| drain | 500 | 16.2 ms | 33.1 ms | 38.3 ms | 27.1% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.5% |
| **pipeline** | 500 | 81.1 ms | 135.5 ms | 145.3 ms | 100% |

Pipeline p50 81.1 ms of end-to-end p50 456.3 ms — the decomposition accounts for about 18% of the measured latency; the remaining 375.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:54:29Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 734.5 ms | 1215.1 ms | 1249.5 ms | 14.6 ms | 1253.9 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 355.6 ms | 557.0 ms | 568.3 ms | 6.7 ms | 570.0 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 391.6 ms | 703.0 ms | 711.5 ms | 3.8 ms | 712.5 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.9 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 2.0 ms | 2.7 ms | 2.0% |
| outbox_commit | 1000 | 62.7 ms | 131.9 ms | 143.2 ms | 64.2% |
| drain | 1000 | 21.0 ms | 54.6 ms | 83.4 ms | 31.9% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.1 ms | 0.5% |
| **pipeline** | 1000 | 92.9 ms | 142.4 ms | 150.7 ms | 100% |

Pipeline p50 92.9 ms of end-to-end p50 734.5 ms — the decomposition accounts for about 13% of the measured latency; the remaining 641.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.7 ms | 1.1 ms | 1.1% |
| reconstruct | 500 | 1.4 ms | 1.7 ms | 2.4 ms | 2.8% |
| outbox_commit | 500 | 53.4 ms | 121.3 ms | 128.5 ms | 68.2% |
| drain | 500 | 13.9 ms | 27.9 ms | 30.1 ms | 26.9% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.4% |
| **pipeline** | 500 | 71.9 ms | 127.5 ms | 133.4 ms | 100% |

Pipeline p50 71.9 ms of end-to-end p50 355.6 ms — the decomposition accounts for about 20% of the measured latency; the remaining 283.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.6% |
| reconstruct | 500 | 1.5 ms | 2.0 ms | 2.5 ms | 3.9% |
| outbox_commit | 500 | 57.2 ms | 128.7 ms | 142.7 ms | 68.1% |
| drain | 500 | 13.2 ms | 27.6 ms | 32.3 ms | 25.2% |
| publish | 500 | 0.2 ms | 0.4 ms | 0.8 ms | 0.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.5 ms | 0.6% |
| **pipeline** | 500 | 76.7 ms | 134.2 ms | 147.6 ms | 100% |

Pipeline p50 76.7 ms of end-to-end p50 391.6 ms — the decomposition accounts for about 20% of the measured latency; the remaining 314.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:56:53Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 671.9 ms | 1158.0 ms | 1186.5 ms | 13.2 ms | 1193.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 380.1 ms | 563.5 ms | 576.3 ms | 7.0 ms | 579.9 ms | 0 | 0 | 0.2 ms |
| 10 | adapter | 500 | 402.6 ms | 649.3 ms | 653.3 ms | 3.6 ms | 654.8 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.7 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 1.8 ms | 2.5 ms | 2.0% |
| outbox_commit | 1000 | 61.6 ms | 129.5 ms | 138.9 ms | 64.4% |
| drain | 1000 | 21.0 ms | 51.7 ms | 64.4 ms | 31.7% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.5% |
| **pipeline** | 1000 | 90.1 ms | 137.5 ms | 145.9 ms | 100% |

Pipeline p50 90.1 ms of end-to-end p50 671.9 ms — the decomposition accounts for about 13% of the measured latency; the remaining 581.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.1 ms | 1.1% |
| reconstruct | 500 | 1.4 ms | 1.8 ms | 2.4 ms | 2.8% |
| outbox_commit | 500 | 54.0 ms | 123.2 ms | 135.3 ms | 68.1% |
| drain | 500 | 14.2 ms | 28.0 ms | 30.5 ms | 26.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.5% |
| store | 500 | 0.2 ms | 0.5 ms | 0.6 ms | 0.6% |
| **pipeline** | 500 | 72.1 ms | 130.1 ms | 139.4 ms | 100% |

Pipeline p50 72.1 ms of end-to-end p50 380.1 ms — the decomposition accounts for about 19% of the measured latency; the remaining 308.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.6% |
| reconstruct | 500 | 1.4 ms | 2.0 ms | 2.4 ms | 3.9% |
| outbox_commit | 500 | 52.0 ms | 122.5 ms | 130.4 ms | 66.4% |
| drain | 500 | 14.5 ms | 29.2 ms | 35.2 ms | 26.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.7% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.6% |
| **pipeline** | 500 | 73.9 ms | 128.7 ms | 134.4 ms | 100% |

Pipeline p50 73.9 ms of end-to-end p50 402.6 ms — the decomposition accounts for about 18% of the measured latency; the remaining 328.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T21:59:16Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 729.9 ms | 1209.4 ms | 1221.1 ms | 13.6 ms | 1224.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 376.1 ms | 610.1 ms | 621.6 ms | 7.0 ms | 623.3 ms | 0 | 0 | 0.1 ms |
| 10 | adapter | 500 | 401.6 ms | 688.9 ms | 697.5 ms | 3.2 ms | 699.0 ms | 0 | 0 | 0.1 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 2.2 ms | 2.8 ms | 2.0% |
| outbox_commit | 1000 | 62.0 ms | 130.9 ms | 144.8 ms | 64.1% |
| drain | 1000 | 21.5 ms | 54.1 ms | 66.8 ms | 32.1% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.2 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.3 ms | 0.5% |
| **pipeline** | 1000 | 92.1 ms | 140.7 ms | 151.8 ms | 100% |

Pipeline p50 92.1 ms of end-to-end p50 729.9 ms — the decomposition accounts for about 13% of the measured latency; the remaining 637.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.7 ms | 1.2 ms | 1.1% |
| reconstruct | 500 | 1.4 ms | 1.8 ms | 2.5 ms | 2.7% |
| outbox_commit | 500 | 54.4 ms | 123.0 ms | 132.6 ms | 67.3% |
| drain | 500 | 15.3 ms | 30.9 ms | 33.8 ms | 27.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.6% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.5% |
| **pipeline** | 500 | 75.9 ms | 129.2 ms | 137.3 ms | 100% |

Pipeline p50 75.9 ms of end-to-end p50 376.1 ms — the decomposition accounts for about 20% of the measured latency; the remaining 300.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.9 ms | 1.2 ms | 1.5% |
| reconstruct | 500 | 1.4 ms | 2.2 ms | 2.7 ms | 3.8% |
| outbox_commit | 500 | 55.3 ms | 126.5 ms | 142.7 ms | 67.0% |
| drain | 500 | 13.8 ms | 30.1 ms | 34.5 ms | 26.3% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.8 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.6% |
| **pipeline** | 500 | 74.4 ms | 131.5 ms | 148.7 ms | 100% |

Pipeline p50 74.4 ms of end-to-end p50 401.6 ms — the decomposition accounts for about 19% of the measured latency; the remaining 327.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-17T22:01:39Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 1000 | 1000 | 0.0000% | 0/499500 | 0 | 0 | 0/1000 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 1000 | 704.7 ms | 1190.8 ms | 1223.1 ms | 13.8 ms | 1228.7 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 407.9 ms | 627.9 ms | 639.8 ms | 6.6 ms | 641.2 ms | 0 | 0 | 0.1 ms |
| 10 | adapter | 500 | 403.1 ms | 673.2 ms | 680.7 ms | 2.9 ms | 681.5 ms | 0 | 0 | 0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.6 ms | 0.8 ms | 1.2 ms | 0.8% |
| reconstruct | 1000 | 1.5 ms | 2.2 ms | 2.7 ms | 2.0% |
| outbox_commit | 1000 | 62.1 ms | 131.6 ms | 143.0 ms | 63.8% |
| drain | 1000 | 21.7 ms | 51.3 ms | 67.2 ms | 32.4% |
| publish | 1000 | 0.3 ms | 0.7 ms | 1.3 ms | 0.5% |
| store | 1000 | 0.3 ms | 0.7 ms | 1.0 ms | 0.5% |
| **pipeline** | 1000 | 91.9 ms | 141.1 ms | 149.8 ms | 100% |

Pipeline p50 91.9 ms of end-to-end p50 704.7 ms — the decomposition accounts for about 13% of the measured latency; the remaining 612.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.7 ms | 1.1 ms | 1.0% |
| reconstruct | 500 | 1.4 ms | 1.8 ms | 2.5 ms | 2.5% |
| outbox_commit | 500 | 58.3 ms | 123.2 ms | 131.2 ms | 67.7% |
| drain | 500 | 15.8 ms | 30.7 ms | 34.5 ms | 27.9% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.5% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.4% |
| **pipeline** | 500 | 78.0 ms | 129.2 ms | 138.0 ms | 100% |

Pipeline p50 78.0 ms of end-to-end p50 407.9 ms — the decomposition accounts for about 19% of the measured latency; the remaining 329.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.6 ms | 0.8 ms | 1.2 ms | 1.5% |
| reconstruct | 500 | 1.5 ms | 1.9 ms | 2.5 ms | 3.9% |
| outbox_commit | 500 | 56.5 ms | 124.0 ms | 134.0 ms | 66.9% |
| drain | 500 | 14.7 ms | 28.4 ms | 31.1 ms | 26.2% |
| publish | 500 | 0.2 ms | 0.5 ms | 0.9 ms | 0.8% |
| store | 500 | 0.2 ms | 0.4 ms | 0.6 ms | 0.7% |
| **pipeline** | 500 | 75.9 ms | 130.5 ms | 139.4 ms | 100% |

Pipeline p50 75.9 ms of end-to-end p50 403.1 ms — the decomposition accounts for about 19% of the measured latency; the remaining 327.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

