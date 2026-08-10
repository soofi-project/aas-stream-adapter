# Dual-write vs. CDC: event ordering

BaSyx Java's Kafka/MQTT repository features publish inside the request path: they write the element, read it back, and publish what the read returned, with no transaction spanning the two. The adapter publishes from the MongoDB change stream, whose delivery order is the oplog order. Both run at the same time against the same load, on separate topics of the same broker, scored against the same ground truth — so run-to-run variance cannot account for a difference between them.

Three defect classes, not one. The re-read means a value that lost the race is never published while the winner's is published twice, so the damage is loss and duplication as well as reordering.

| Defect | Definition |
|---|---|
| Inversion | broker order contradicts commit order, over pairs present in both |
| Lost | a committed value that no event ever carried |
| Stale | a value published more often than it was committed |
| Unexpected | an event carrying a value that was never committed — a leaking measurement, not a publisher defect |

## mongo-kafka (kafka)

Probe element `OrderingProbe` on `urn:synthetic:writepath:submodel:000000:00`, 2026-08-10T09:19:05Z.

### Sanity gate (concurrency 1)

Passed: both arms reported zero of every defect class without concurrency.

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 100 | 100 | 0.0000% | 0/4950 | 0 | 0 | 0 |

### Sweep

| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Unexpected |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 1 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 2 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/36315 | 230 | 230 | 0 |
| 2 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 5 | basyx | `submodel-events` | 500 | 500 | 0.0000% | 0/8256 | 371 | 371 | 0 |
| 5 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 10 | basyx | `submodel-events` | 500 | 500 | 0.0091% | 1/11026 | 351 | 351 | 0 |
| 10 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 20 | basyx | `submodel-events` | 500 | 500 | 0.0170% | 1/5886 | 391 | 391 | 0 |
| 20 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |
| 50 | basyx | `submodel-events` | 500 | 500 | 0.4190% | 33/7875 | 374 | 374 | 0 |
| 50 | adapter | `ordering-adapter` | 500 | 500 | 0.0000% | 0/124750 | 0 | 0 | 0 |

