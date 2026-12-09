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

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:06:45Z.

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
| 1 | adapter | 1000 | 10869.9 ms | 19297.2 ms | 19330.7 ms | 136.1 ms | 19339.8 ms | 0 | 0 | 1.4 ms |
| 1 | adapter | 500 | 5944.6 ms | 9500.0 ms | 9504.2 ms | 32.1 ms | 9506.4 ms | 0 | 0 | -0.0 ms |
| 10 | adapter | 500 | 6017.2 ms | 9645.7 ms | 9713.5 ms | 31.1 ms | 9715.7 ms | 0 | 0 | -0.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.6 ms | 2.3 ms | 0.1% |
| reconstruct | 1000 | 18.6 ms | 23.0 ms | 24.9 ms | 2.5% |
| outbox_commit | 1000 | 745.2 ms | 1346.1 ms | 1431.3 ms | 79.5% |
| drain | 1000 | 118.5 ms | 211.5 ms | 228.6 ms | 17.5% |
| publish | 1000 | 1.6 ms | 5.1 ms | 6.9 ms | 0.3% |
| store | 1000 | 0.5 ms | 1.1 ms | 2.0 ms | 0.1% |
| **pipeline** | 1000 | 886.3 ms | 1403.9 ms | 1486.2 ms | 100% |

Pipeline p50 886.3 ms of end-to-end p50 10869.9 ms — the decomposition accounts for about 8% of the measured latency; the remaining 9983.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.6 ms | 2.7 ms | 0.1% |
| reconstruct | 500 | 18.4 ms | 22.5 ms | 24.9 ms | 2.9% |
| outbox_commit | 500 | 706.2 ms | 1311.4 ms | 1379.5 ms | 79.0% |
| drain | 500 | 110.0 ms | 202.0 ms | 213.5 ms | 17.6% |
| publish | 500 | 1.4 ms | 5.3 ms | 7.0 ms | 0.3% |
| store | 500 | 0.4 ms | 1.0 ms | 1.8 ms | 0.1% |
| **pipeline** | 500 | 845.9 ms | 1368.2 ms | 1430.4 ms | 100% |

Pipeline p50 845.9 ms of end-to-end p50 5944.6 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5098.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.8 ms | 3.4 ms | 0.1% |
| reconstruct | 500 | 18.3 ms | 22.7 ms | 24.0 ms | 3.0% |
| outbox_commit | 500 | 695.6 ms | 1315.9 ms | 1385.4 ms | 79.2% |
| drain | 500 | 107.6 ms | 203.8 ms | 214.4 ms | 17.3% |
| publish | 500 | 1.4 ms | 4.4 ms | 6.6 ms | 0.3% |
| store | 500 | 0.4 ms | 1.0 ms | 2.6 ms | 0.1% |
| **pipeline** | 500 | 832.7 ms | 1371.1 ms | 1438.2 ms | 100% |

Pipeline p50 832.7 ms of end-to-end p50 6017.2 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5184.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:09:49Z.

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
| 1 | adapter | 1000 | 10809.3 ms | 19247.5 ms | 19283.6 ms | 152.2 ms | 19292.5 ms | 0 | 0 | 0.7 ms |
| 1 | adapter | 500 | 5358.5 ms | 9520.3 ms | 9533.1 ms | 59.7 ms | 9538.5 ms | 0 | 0 | 0.1 ms |
| 10 | adapter | 500 | 5941.8 ms | 9629.9 ms | 9715.6 ms | 34.6 ms | 9717.6 ms | 0 | 0 | 1.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.6 ms | 2.8 ms | 0.1% |
| reconstruct | 1000 | 18.7 ms | 23.0 ms | 25.6 ms | 2.5% |
| outbox_commit | 1000 | 743.2 ms | 1354.8 ms | 1424.7 ms | 79.3% |
| drain | 1000 | 117.6 ms | 215.5 ms | 242.2 ms | 17.7% |
| publish | 1000 | 1.5 ms | 5.5 ms | 7.5 ms | 0.3% |
| store | 1000 | 0.5 ms | 1.2 ms | 2.4 ms | 0.1% |
| **pipeline** | 1000 | 886.4 ms | 1409.8 ms | 1479.8 ms | 100% |

Pipeline p50 886.4 ms of end-to-end p50 10809.3 ms — the decomposition accounts for about 8% of the measured latency; the remaining 9922.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.5 ms | 1.9 ms | 0.1% |
| reconstruct | 500 | 18.3 ms | 22.7 ms | 24.6 ms | 2.7% |
| outbox_commit | 500 | 702.8 ms | 1319.8 ms | 1392.5 ms | 79.5% |
| drain | 500 | 107.6 ms | 204.0 ms | 214.9 ms | 17.3% |
| publish | 500 | 1.5 ms | 4.2 ms | 6.8 ms | 0.3% |
| store | 500 | 0.4 ms | 0.9 ms | 1.7 ms | 0.1% |
| **pipeline** | 500 | 840.3 ms | 1375.9 ms | 1440.3 ms | 100% |

Pipeline p50 840.3 ms of end-to-end p50 5358.5 ms — the decomposition accounts for about 16% of the measured latency; the remaining 4518.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.8 ms | 3.2 ms | 0.2% |
| reconstruct | 500 | 18.3 ms | 22.7 ms | 25.3 ms | 3.0% |
| outbox_commit | 500 | 691.0 ms | 1313.7 ms | 1389.9 ms | 78.9% |
| drain | 500 | 109.5 ms | 206.9 ms | 217.6 ms | 17.5% |
| publish | 500 | 1.4 ms | 4.6 ms | 7.2 ms | 0.3% |
| store | 500 | 0.4 ms | 1.0 ms | 2.3 ms | 0.1% |
| **pipeline** | 500 | 832.0 ms | 1369.4 ms | 1434.1 ms | 100% |

Pipeline p50 832.0 ms of end-to-end p50 5941.8 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5109.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:12:54Z.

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
| 1 | adapter | 1000 | 9754.1 ms | 18309.0 ms | 19176.0 ms | 39.1 ms | 19186.4 ms | 0 | 0 | 0.7 ms |
| 1 | adapter | 500 | 6091.5 ms | 9529.4 ms | 9542.6 ms | 36.6 ms | 9546.9 ms | 0 | 0 | 0.5 ms |
| 10 | adapter | 500 | 5865.8 ms | 9549.4 ms | 9692.2 ms | 33.2 ms | 9693.6 ms | 0 | 0 | 0.9 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.6 ms | 3.1 ms | 0.1% |
| reconstruct | 1000 | 18.6 ms | 22.8 ms | 24.5 ms | 2.5% |
| outbox_commit | 1000 | 739.6 ms | 1345.1 ms | 1423.7 ms | 79.4% |
| drain | 1000 | 117.8 ms | 212.0 ms | 225.6 ms | 17.6% |
| publish | 1000 | 1.6 ms | 5.1 ms | 7.3 ms | 0.3% |
| store | 1000 | 0.4 ms | 1.1 ms | 2.5 ms | 0.1% |
| **pipeline** | 1000 | 881.1 ms | 1403.5 ms | 1477.2 ms | 100% |

Pipeline p50 881.1 ms of end-to-end p50 9754.1 ms — the decomposition accounts for about 9% of the measured latency; the remaining 8873.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.6 ms | 2.6 ms | 0.1% |
| reconstruct | 500 | 18.1 ms | 22.0 ms | 24.0 ms | 2.7% |
| outbox_commit | 500 | 722.1 ms | 1295.9 ms | 1379.6 ms | 79.8% |
| drain | 500 | 110.3 ms | 199.8 ms | 212.0 ms | 17.0% |
| publish | 500 | 1.4 ms | 4.7 ms | 7.2 ms | 0.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.4 ms | 0.1% |
| **pipeline** | 500 | 852.8 ms | 1350.2 ms | 1422.1 ms | 100% |

Pipeline p50 852.8 ms of end-to-end p50 6091.5 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5238.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.7 ms | 3.1 ms | 0.1% |
| reconstruct | 500 | 18.3 ms | 22.5 ms | 25.2 ms | 3.0% |
| outbox_commit | 500 | 687.2 ms | 1318.7 ms | 1384.4 ms | 79.1% |
| drain | 500 | 107.2 ms | 205.2 ms | 217.9 ms | 17.4% |
| publish | 500 | 1.5 ms | 4.0 ms | 6.2 ms | 0.3% |
| store | 500 | 0.4 ms | 0.8 ms | 1.9 ms | 0.1% |
| **pipeline** | 500 | 827.0 ms | 1370.7 ms | 1428.2 ms | 100% |

Pipeline p50 827.0 ms of end-to-end p50 5865.8 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5038.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:15:53Z.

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
| 1 | adapter | 1000 | 9900.7 ms | 18324.9 ms | 19144.4 ms | 39.1 ms | 19151.1 ms | 0 | 0 | 0.2 ms |
| 1 | adapter | 500 | 5330.2 ms | 9705.9 ms | 9713.0 ms | 58.9 ms | 9715.2 ms | 0 | 0 | -0.4 ms |
| 10 | adapter | 500 | 5978.2 ms | 9664.4 ms | 9668.4 ms | 36.0 ms | 9671.0 ms | 0 | 0 | 1.2 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.6 ms | 3.1 ms | 0.1% |
| reconstruct | 1000 | 18.6 ms | 22.7 ms | 24.4 ms | 2.5% |
| outbox_commit | 1000 | 735.5 ms | 1341.9 ms | 1415.2 ms | 79.3% |
| drain | 1000 | 117.5 ms | 212.2 ms | 228.2 ms | 17.7% |
| publish | 1000 | 1.6 ms | 5.1 ms | 7.1 ms | 0.3% |
| store | 1000 | 0.5 ms | 1.2 ms | 2.2 ms | 0.1% |
| **pipeline** | 1000 | 879.3 ms | 1399.3 ms | 1463.2 ms | 100% |

Pipeline p50 879.3 ms of end-to-end p50 9900.7 ms — the decomposition accounts for about 9% of the measured latency; the remaining 9021.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.7 ms | 2.5 ms | 0.1% |
| reconstruct | 500 | 18.5 ms | 22.6 ms | 25.2 ms | 2.7% |
| outbox_commit | 500 | 708.8 ms | 1337.2 ms | 1424.2 ms | 79.4% |
| drain | 500 | 107.9 ms | 209.1 ms | 221.9 ms | 17.4% |
| publish | 500 | 1.5 ms | 4.3 ms | 6.3 ms | 0.3% |
| store | 500 | 0.4 ms | 1.1 ms | 2.1 ms | 0.1% |
| **pipeline** | 500 | 849.9 ms | 1397.9 ms | 1474.7 ms | 100% |

Pipeline p50 849.9 ms of end-to-end p50 5330.2 ms — the decomposition accounts for about 16% of the measured latency; the remaining 4480.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.7 ms | 2.8 ms | 0.1% |
| reconstruct | 500 | 18.1 ms | 23.2 ms | 25.2 ms | 3.0% |
| outbox_commit | 500 | 699.1 ms | 1304.4 ms | 1377.1 ms | 79.3% |
| drain | 500 | 107.6 ms | 202.7 ms | 212.9 ms | 17.3% |
| publish | 500 | 1.4 ms | 4.9 ms | 7.2 ms | 0.3% |
| store | 500 | 0.4 ms | 0.9 ms | 1.6 ms | 0.1% |
| **pipeline** | 500 | 835.1 ms | 1357.6 ms | 1423.0 ms | 100% |

Pipeline p50 835.1 ms of end-to-end p50 5978.2 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5143.1 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (kafka)

Probe element `Payload.OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-12-08T01:19:03Z.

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
| 1 | adapter | 1000 | 10379.4 ms | 18934.1 ms | 19256.1 ms | 45.6 ms | 19272.0 ms | 0 | 0 | 1.6 ms |
| 1 | adapter | 500 | 5390.0 ms | 9653.1 ms | 9677.2 ms | 59.1 ms | 9681.0 ms | 0 | 0 | 1.6 ms |
| 10 | adapter | 500 | 5954.0 ms | 9695.9 ms | 9777.8 ms | 35.1 ms | 9779.6 ms | 0 | 0 | 1.3 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 1000 | 0.8 ms | 1.7 ms | 2.6 ms | 0.1% |
| reconstruct | 1000 | 18.7 ms | 23.2 ms | 25.2 ms | 2.5% |
| outbox_commit | 1000 | 742.9 ms | 1356.0 ms | 1425.3 ms | 79.0% |
| drain | 1000 | 121.6 ms | 217.4 ms | 238.1 ms | 17.9% |
| publish | 1000 | 1.6 ms | 5.7 ms | 8.0 ms | 0.3% |
| store | 1000 | 0.4 ms | 1.2 ms | 2.1 ms | 0.1% |
| **pipeline** | 1000 | 894.6 ms | 1412.7 ms | 1476.9 ms | 100% |

Pipeline p50 894.6 ms of end-to-end p50 10379.4 ms — the decomposition accounts for about 9% of the measured latency; the remaining 9484.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.6 ms | 2.6 ms | 0.1% |
| reconstruct | 500 | 18.7 ms | 22.1 ms | 23.9 ms | 2.7% |
| outbox_commit | 500 | 708.9 ms | 1332.6 ms | 1403.4 ms | 79.7% |
| drain | 500 | 106.8 ms | 203.8 ms | 212.6 ms | 17.1% |
| publish | 500 | 1.4 ms | 4.3 ms | 7.1 ms | 0.3% |
| store | 500 | 0.4 ms | 0.9 ms | 1.3 ms | 0.1% |
| **pipeline** | 500 | 852.4 ms | 1387.3 ms | 1446.9 ms | 100% |

Pipeline p50 852.4 ms of end-to-end p50 5390.0 ms — the decomposition accounts for about 16% of the measured latency; the remaining 4537.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| apply | 500 | 0.8 ms | 1.7 ms | 2.9 ms | 0.1% |
| reconstruct | 500 | 18.6 ms | 22.4 ms | 25.3 ms | 3.0% |
| outbox_commit | 500 | 703.1 ms | 1325.0 ms | 1394.9 ms | 79.1% |
| drain | 500 | 109.2 ms | 205.5 ms | 217.5 ms | 17.3% |
| publish | 500 | 1.5 ms | 4.9 ms | 7.5 ms | 0.3% |
| store | 500 | 0.4 ms | 1.0 ms | 1.4 ms | 0.1% |
| **pipeline** | 500 | 836.4 ms | 1377.1 ms | 1442.0 ms | 100% |

Pipeline p50 836.4 ms of end-to-end p50 5954.0 ms — the decomposition accounts for about 14% of the measured latency; the remaining 5117.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

