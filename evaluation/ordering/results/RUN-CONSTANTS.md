# Ordering run — recorded constants (mongo-kafka, 2026-08-10)

Recorded alongside the numbers so the run is reproducible, the way the
write-path results do it (`../../docs/writepath-results.md`). `README.md` in
this directory is re-rendered on every run; this file is hand-maintained.

## Result files

| File | Run |
|---|---|
| `mongo-kafka_20260810T091905Z.json` | Kafka arm, first successful sweep |

## Stack constants

| Constant | Value | Source |
|----------|-------|--------|
| BaSyx Java | `2.0.0-milestone-10` | `BASYX_VERSION` in `deploy/compose/.env` |
| MongoDB | `8.0.9` | `MONGODB_VERSION` |
| Kafka | `7.9.1` (Confluent cp-kafka, KRaft single-node) | `KAFKA_VERSION` |
| Pre-image retention | `3600 s` | `docker-compose.writepath.preimage-retention.yml` |
| BaSyx limit | 4 CPU / 4 GiB | `docker-compose.writepath.limits.yml` |
| Database limit | 4 CPU / 8 GiB | `docker-compose.writepath.limits.yml` |
| Kafka limit | 2 CPU / 2 GiB | `docker-compose.writepath.limits.yml` |
| Adapter limit | 2 CPU / 1 GiB | `docker-compose.writepath.mongo-adapter.yml` |
| Host headroom | 24 CPUs / 31 GiB in the Docker VM; harness runs on the host | `docker info` |

Same constants as the write-path runs (#128) — the two evaluations share the
overlays and the limits on purpose.

## Dataset

Synthetic dataset (`evaluation/dataset/`): **40,000 shells / 240,000
submodels**, idPrefix `urn:synthetic:writepath`, restored from the
`synthetic.mongo.archive.gz` snapshot — the identical dataset and snapshot
the write-path runs measured against. Seeded into an arm brought up with an
empty seed directory (the committed `deploy/compose/aasx/` seed cannot start
the Java stack, #135), adapter started only after the restore.

Probe: element `OrderingProbe` (`xs:long`, created by the harness) on
submodel `urn:synthetic:writepath:submodel:000000:00`.

## Adapter under test

Image `aas-stream-adapter:e39737e` — main at `6fc851f` plus the two bug
fixes this run exposed, merged locally for the build:

- `2494a2a` — kafka sink `BatchSize=1` (#147); without it every event cost
  ~2.1 s (kafka-go default batching) and the first attempt of this run
  collapsed before the gate (see
  `../../../docs/knowledge/findings/mongodb/kafka-go-batch-latenz.md`).
- `2170153` — `fullDocument=whenAvailable` on the submodel/aas sources
  (#146); the first attempt measured the UpdateLookup fetch-time race:
  lost=98 / stale=98 of 100 at concurrency 1 (see
  `../../../docs/knowledge/findings/mongodb/update-lookup-spaetes-post-image.md`).

Once #146/#147 are merged the measured state is main.

## Harness parameters

| Parameter | Value |
|---|---|
| `ORDERING_CONFIG` | `mongo-kafka` |
| Gate ops / sweep ops per cell | 100 / 500 |
| Concurrency levels | 1, 2, 5, 10, 20, 50 |
| Settle | 15 s |
| Topics | `submodel-events` (BaSyx), `ordering-adapter` (adapter), one partition each |

## Protocol notes

- One run per configuration. The write-path warm-up finding (first sweep is
  JVM warm-up) does not transfer: the ordering metrics are defect counts,
  not latencies, and the sanity gate precedes the sweep.
- The sanity gate settled the question #144 posed: after the two fixes it
  passes (both arms all-zero at concurrency 1); the pre-fix attempt is the
  evidence recorded in the two findings above.
- Bring-up per the *ordering run* section of `../../compose/README.md`,
  with the dataset overlay on an empty seed directory and the
  snapshot-restore sequence of `run-arm.sh` (adapter last).
