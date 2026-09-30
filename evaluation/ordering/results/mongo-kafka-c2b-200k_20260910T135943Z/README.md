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

## mongo-kafka-c2b-200k (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000009:00`, 2026-09-10T14:00:49Z.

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
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0242% | 3/12403 | 342 | 342 | 0/158 | 0 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0/500 | 0 | 0 |

### Commit-to-broker latency

Broker arrival minus arrival at an independent reader of the database log, both stamped on the host clock in the harness process — one clock, so no skew to reconcile. It is **not** the true commit-to-broker interval: the ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. Every figure below therefore under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap between host receipt and the database's own commit instant, which mixes the reader's delay with the host-to-database clock offset and cannot separate them.

Negative samples are kept, not clamped. An in-request publisher writes and publishes inside the request, so its event can reach the broker before the commit is readable from the log at all — clamping would erase exactly that.

| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | 1000 | 1.3 ms | 4.4 ms | 6.5 ms | -9.0 ms | 12.0 ms | 176 | 0 | 6.2 ms |
| 1 | adapter | 1000 | 4723.1 ms | 8579.9 ms | 8940.8 ms | 24.7 ms | 9042.1 ms | 0 | 0 | 6.2 ms |
| 1 | basyx | 500 | -1.0 ms | 1.1 ms | 2.6 ms | -17.4 ms | 7.0 ms | 298 | 0 | 7.7 ms |
| 1 | adapter | 500 | 3171.2 ms | 5229.8 ms | 5412.0 ms | 26.1 ms | 5449.5 ms | 0 | 0 | 7.7 ms |
| 10 | basyx | 158 | -1703.9 ms | -206.2 ms | -1.3 ms | -2808.0 ms | 0.0 ms | 157 | 342 | 1661.7 ms |
| 10 | adapter | 500 | 3207.2 ms | 5780.8 ms | 6021.7 ms | 19.4 ms | 6077.8 ms | 0 | 0 | 1661.7 ms |

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 1000 | 0.1 ms | 0.5 ms | 0.8 ms | 0.9% |
| reconstruct | 1000 | 18.7 ms | 22.3 ms | 24.2 ms | 91.2% |
| handoff | 1000 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 1000 | 0.9 ms | 1.6 ms | 2.3 ms | 4.7% |
| store | 1000 | 0.6 ms | 1.2 ms | 2.2 ms | 3.2% |
| **pipeline** | 1000 | 20.6 ms | 24.8 ms | 26.9 ms | 100% |

Pipeline p50 20.6 ms of end-to-end p50 4723.1 ms — the decomposition accounts for about 0% of the measured latency; the remaining 4702.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 1000; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=1. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.5 ms | 0.9 ms | 0.9% |
| reconstruct | 500 | 18.0 ms | 21.8 ms | 23.5 ms | 92.3% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.7 ms | 1.2 ms | 1.7 ms | 4.0% |
| store | 500 | 0.5 ms | 0.9 ms | 1.4 ms | 2.7% |
| **pipeline** | 500 | 19.5 ms | 23.5 ms | 25.5 ms | 100% |

Pipeline p50 19.5 ms of end-to-end p50 3171.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3151.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | p95 | p99 | Share |
|---|---:|---:|---:|---:|---:|
| receive | 500 | 0.1 ms | 0.6 ms | 0.8 ms | 0.9% |
| reconstruct | 500 | 17.4 ms | 22.6 ms | 28.5 ms | 92.2% |
| handoff | 500 | 0.0 ms | 0.0 ms | 0.0 ms | 0.0% |
| publish | 500 | 0.8 ms | 1.2 ms | 1.6 ms | 4.1% |
| store | 500 | 0.5 ms | 0.9 ms | 1.2 ms | 2.8% |
| **pipeline** | 500 | 18.9 ms | 24.3 ms | 31.6 ms | 100% |

Pipeline p50 18.9 ms of end-to-end p50 3207.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3188.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 500; unmatched 0; orphan spans 0; duplicate commit keys 0.

