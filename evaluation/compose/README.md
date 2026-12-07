# Evaluation compose overlays

Docker Compose overlays layered on the adapter's `../../deploy/compose/` stack
rather than duplicating it. These cover the **write-path evaluation** and the
**ordering evaluation**; further overlays land here as the remaining evaluation
dimensions are implemented.

The write-path evaluation asks whether the adapter slows the AAS service
*itself*: it measures **client-observed AAS REST write latency**, not
event-pipeline latency.

The harness that drives these, the amplification counters and the
run itself sit on top of these overlays.

## The configurations

### MongoDB / BaSyx Java

| ID | Setup | Overlays on top of the base |
|----|-------|------------------------------|
| C0 | No eventing, no pre-images | limits, preimage-retention |
| C1 | BaSyx built-in Kafka eventing, no adapter | + `mongo-c1` |
| C2a | Adapter, pre-images **off** | + `adapter.mongo-kafka`, `mongo-adapter`, `mongo-c2a` |
| C2b | Adapter, pre-images **on** | + `adapter.mongo-kafka`, `mongo-adapter`, `mongo-c2b` |

### PostgreSQL / BaSyx Go

| ID | Setup | Overlays on top of the base |
|----|-------|------------------------------|
| C0 | `wal_level=replica`, no adapter | limits, `postgres-c0` |
| C1 | `wal_level=replica`, BaSyx Go's own transactional outbox + Kafka sink, no adapter | limits, `postgres-c1` |
| C2 | `wal_level=logical` + slot + adapter | limits, `postgres-c2` |
| C3 | C2 plus BaSyx Go's outbox with a Kafka sink on its own topic `basyx-outbox-events` (#302) | limits, `postgres-c2`, `postgres-outbox` |

**C1 is BaSyx Go's own eventing** (since release 1.1.0, off by default). Each
write enqueues a CloudEvent in `event_outbox` inside its transaction, and a
dispatcher delivers it to Kafka. C1 differs from C0 in the eventing settings
only. Its events name the changed entity but carry a value only for PCN
records, so C1 measures the writer's cost of the outbox, not an equivalent of
the adapter's events. **No C2a/C2b split**: pre-images are a MongoDB
mechanism.

## Files

| File | Applies to | Purpose |
|------|-----------|---------|
| `docker-compose.writepath.limits.yml` | all eight | Per-container CPU/memory limits |
| `docker-compose.writepath.preimage-retention.yml` | all Mongo arms | Fixes `expireAfterSeconds=3600` |
| `docker-compose.writepath.mongo-c1.yml` | mongo-C1 | Turns on BaSyx's own Kafka eventing |
| `docker-compose.writepath.mongo-adapter.yml` | mongo-C2a, mongo-C2b | Adapter shaping shared by both C2 arms |
| `docker-compose.writepath.mongo-c2a.yml` | mongo-C2a | `EVALUATION_ONLY_LOSSY_NO_PRE_IMAGES=true` |
| `docker-compose.writepath.mongo-c2b.yml` | mongo-C2b | no override (pre-images required) |
| `docker-compose.writepath.postgres-c0.yml` | postgres-C0 | `wal_level=replica` |
| `docker-compose.writepath.postgres-c1.yml` | postgres-C1 | `wal_level=replica` + BaSyx Go eventing with outbox and Kafka sink |
| `docker-compose.writepath.postgres-c2.yml` | postgres-C2 | Introduces the PostgreSQL adapter service |
| `docker-compose.postgres-outbox.yml` | postgres-C3, `postgres-kafka-outbox` | BaSyx Go's outbox with a Kafka sink on its own topic, next to the adapter (#302); keeps `wal_level=logical`. Run it and its baseline `postgres-kafka` (`ORDERING_WORKLOAD=pcn`) at the same `ORDERING_RATE` (campaign: `30,100`, #304) |
| `docker-compose.writepath.dataset.yml` | all eight, opt-in | Mounts `${WRITEPATH_DATASET_DIR}` as the AASX seed |
| `docker-compose.ordering.kafka.yml` | ordering run | BaSyx Kafka eventing **and** the adapter, on separate topics |
| `docker-compose.ordering.mqtt.yml` | ordering run | The same over MQTT |
| `docker-compose.ordering.postgres-noindex.yml` | ordering run, degraded | `SOURCE_CONTENT_READ=live` — content and identity read from the primary at processing time, the deliberately broken half of the PostgreSQL pair (name kept for label continuity) |

`limits.yml` is shared rather than copied per arm on purpose: limits that
differed between arms would confound the very quantity being measured.
`mongo-adapter.yml` exists for the same reason — it holds everything C2a and
C2b have in common, so those two files express *only* the pre-image toggle and
cannot drift apart.

## Recorded constants

The design spec requires these to be fixed and written down, otherwise the
numbers depend on the run rather than on the mechanism.

| Constant | Value | Source |
|----------|-------|--------|
| BaSyx Java | `2.0.0-milestone-10` | `BASYX_VERSION` in `../../deploy/compose/.env` |
| BaSyx Go | `1.1.6` | `BASYX_GO_VERSION` |
| MongoDB | `8.0.9` | `MONGODB_VERSION` |
| PostgreSQL | `16` | `POSTGRESQL_VERSION` |
| Kafka | `7.9.1` (Confluent cp-kafka, KRaft single-node) | `KAFKA_VERSION` |
| Pre-image retention | `3600 s` | `preimage-retention.yml` |
| BaSyx limit | 4 CPU / 4 GiB | `limits.yml` |
| Database limit | 4 CPU / 8 GiB | `limits.yml` |
| Kafka limit | 2 CPU / 2 GiB | `limits.yml` |
| Adapter limit | 2 CPU / 1 GiB | `mongo-adapter.yml`, `postgres-c2.yml` |
| Host headroom | 24 CPUs / 31 GiB in the Docker VM | `docker info` |

The stack is capped at ~12 of 24 CPUs. The load generator runs **on the host**,
not in Compose, and uses the remaining headroom — so it does not compete for
CPU with the stack it is measuring. Adapter CPU contention is a named threat to
validity: co-located, the adapter takes CPU from BaSyx and makes C2 look worse
than the principle warrants, sabotaging the thesis in the direction of a false
negative.

`expireAfterSeconds=3600` is chosen so nothing expires mid-run: runs last
minutes, so the whole run sits inside one retention window and C2b measures the
pre-image *insert* cost rather than a background deletion cost racing the
workload. It is applied to **all** Mongo arms, including those that write no
pre-images, so the constant is identical everywhere instead of being a
difference between arms.

## Running

Three things bite if you skip them.

**1. `deploy/compose/docker-compose.yml` must be the first `-f`.** Compose
resolves relative bind mounts (`./aasx`) and build contexts against the *first*
file's directory. An evaluation file first breaks the AASX seed mount.

**2. `ADAPTER_IMAGE_VERSION` must be exported.** It lives in `up.sh`, not
`.env`, so a plain `docker compose` invocation leaves the image tag empty.

**3. Pass `--profile` *and* name the services you want on `up`.** The two do
different jobs and both are needed.

`--profile` selects which services exist in the project at all. It is not
optional even though the service names are given explicitly: the Mongo adapter
services carry no profile of their own but `depends_on` `mongo` and `kafka`,
which do. Compose validates `depends_on` against the project before it looks at
the names on the command line, so without the profiles the C2 arms fail with
`service "adapter-submodel" depends on undefined service "mongo"`.

Naming the services then selects which of them actually start. This is what
keeps the arm lean: the profiles pull in registries, discovery, a standalone
submodel-service and web UIs, and a submodel PATCH touches none of them — but
each costs RAM, JVM startup, and CPU that the measurement is trying to
attribute. `up -d <names>` starts exactly those plus their `depends_on`.

> Disabling them from an overlay does **not** work, which is worth knowing
> before trying: Compose *appends* to `profiles:` on merge rather than
> replacing it, so `profiles: [disabled]` on `aas-registry` yields
> `["aas-java-mongo", "disabled"]` — and a service runs if **any** of its
> profiles is selected. The trick only works for services that have no profile
> to begin with, which is why `mongo-adapter.yml` can use it on the adapters.

Run from the repo root. `mongo-preimage-retention` pulls in
`mongo-init-replicaset` (and thus `mongo`, `mongo-keyfile-init`) via
`depends_on`, so the single-node replica set that change streams require comes
up with it.

### mongo-C0 — no eventing, no pre-images

```bash
export ADAPTER_IMAGE_VERSION=$(git rev-parse --short HEAD)
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.preimage-retention.yml \
  --env-file deploy/compose/.env \
  --profile aas-java-mongo --profile kafka \
  up -d mongo aas-environment kafka mongo-preimage-retention
```

### mongo-C1 — BaSyx built-in Kafka eventing

```bash
export ADAPTER_IMAGE_VERSION=$(git rev-parse --short HEAD)
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.preimage-retention.yml \
  -f evaluation/compose/docker-compose.writepath.mongo-c1.yml \
  --env-file deploy/compose/.env \
  --profile aas-java-mongo --profile kafka \
  up -d mongo aas-environment kafka mongo-preimage-retention
```

### mongo-C2a — adapter, pre-images off

```bash
export ADAPTER_IMAGE_VERSION=$(git rev-parse --short HEAD)
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.adapter.mongo-kafka.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.preimage-retention.yml \
  -f evaluation/compose/docker-compose.writepath.mongo-adapter.yml \
  -f evaluation/compose/docker-compose.writepath.mongo-c2a.yml \
  --env-file deploy/compose/.env \
  --profile aas-java-mongo --profile kafka \
  up -d --build mongo aas-environment kafka mongo-preimage-retention adapter-submodel
```

### mongo-C2b — adapter, pre-images on

As C2a, with `mongo-c2b.yml` in place of `mongo-c2a.yml`.

### postgres-C0 — wal_level=replica

```bash
export ADAPTER_IMAGE_VERSION=$(git rev-parse --short HEAD)
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.postgres-c0.yml \
  --env-file deploy/compose/.env \
  --profile aas-go-postgres --profile kafka \
  up -d postgresql aas-environment-go kafka
```

`kafka` is up in both PostgreSQL arms (and in mongo-C0) even though nothing
publishes to it, so the host footprint is identical across arms.

### postgres-C1 — BaSyx Go's own outbox, Kafka sink

```bash
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.postgres-c1.yml \
  --env-file deploy/compose/.env \
  --profile aas-go-postgres --profile kafka \
  up -d postgresql aas-environment-go kafka
```

### postgres-C2 — wal_level=logical + slot + adapter

```bash
export ADAPTER_IMAGE_VERSION=$(git rev-parse --short HEAD)
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.postgres-c2.yml \
  --env-file deploy/compose/.env \
  --profile aas-go-postgres --profile kafka \
  up -d --build postgresql aas-environment-go kafka adapter-submodel
```

### Seeding a folder of AAS files

Without further overlays every arm boots with the small MiR100 seed from
`deploy/compose/aasx/` — that is the cheap smoke path for developing against
an arm. `docker-compose.writepath.dataset.yml` bind-mounts a host folder over
the seed path of both runtimes instead, so their own preconfiguration loaders
do the ingest:

```bash
export WRITEPATH_DATASET_DIR=/path/to/aasx   # host folder with the AAS files
# then append to the arm's -f list:
#   -f evaluation/compose/docker-compose.writepath.dataset.yml
```

`run-arm.sh` uses this overlay with an **empty** folder by default: the arms
are seeded from a snapshot, not from files, and pointing the mount at an empty
directory keeps `deploy/compose/aasx/` out of the measurement.

**The measured runs use the synthetic dataset, not a real one.** A run against
a ~39.5k-shell industrial dataset was attempted and abandoned. Two reasons,
both worth knowing before trying again:

- **The numbers did not move.** All four MongoDB arms reproduced the synthetic
  deltas in sign and order of magnitude, and the C0 baseline was identical
  within noise (5.04 vs 5.06 ms at N=1). The write path addresses a submodel
  by id, so it is insensitive to dataset size and document content — which is
  what makes the synthetic dataset a fair stand-in in the first place.
- **BaSyx Go could not load it.** Its preconfiguration loader rejected 60% of
  the files: the data carries German date formats in `xs:date` properties,
  which the fully normalised schema writes into a real PostgreSQL `date`
  column. The database rejects the value, it surfaces as HTTP 500, and the
  file's import aborts part-way — leaving the submodels written before the
  failure behind as orphans without their shell. BaSyx Java's document store
  stores the same property as a string and never notices.

Real AAS data also makes a *worse* working set than generated data, which is
counter-intuitive enough to record: only one top-level Property per file was
writable (the rest being collections and multi-language properties), and those
submodels were the smallest documents in the set by a factor of ten. A
benchmark on that working set measures the thin end of the dataset.

**Ordering for the C2 arms (adapter arms):** bring up database + BaSyx
*without* the adapter service first and let the seeding finish, **then** start
the adapter. Otherwise the seed floods the change stream/WAL with millions of
element events before the measurement starts. Concretely: run the arm's `up`
command *without* `adapter-submodel`, wait until the shell count is stable
(the harness's readiness gate does this — or poll `GET /shells` yourself),
then re-run the same `up` command including `adapter-submodel`.

### Seeding the synthetic dataset

`../dataset/` generates the dataset over the REST API — the measurement
depends on data volume and document size, not on realistic content, and unlike
a machine-local folder a reviewer can reproduce it from this repository. Its
defaults are calibrated against a 200-file sample of an industrial dataset
(6 submodels per shell, 3 top-level Property elements, p50 8.8 kB per
submodel); see the package doc for the figures.

Seed a **running** arm — brought up *without* `adapter-submodel`, see the
ordering note above:

```bash
cd evaluation
DATASET_SHELLS=40000 go test ./dataset/ -tags=integration -v -timeout 0
```

`DATASET_TARGET_SUBMODEL_BYTES` overrides the default ~8.8 kB target size — this
is what the submodel-size axis varies. The synthetic path needs no compose
overlay of its own —
`docker-compose.writepath.dataset.yml` is still in every arm's `-f` list, but
pointed at an empty directory so no file seed competes with the snapshot.

### Seed once per backend, not once per arm

Neither database has a data volume, so every `down -v` between arms discards
the dataset — and `down -v` is mandatory between arms (stale Kafka topics,
leftover `changeStreamPreAndPostImages` flags). Re-seeding six times is what
makes a run expensive.

The arms differ only in database *configuration* (`wal_level`, pre-image
flag), never in schema, so **one logical dump per backend is valid for every
arm of that backend**. `seed-snapshot.sh` takes and replays it:

```bash
# once per backend, against the seeded arm (no adapter running):
evaluation/compose/seed-snapshot.sh wait                    # stable shell count
evaluation/compose/seed-snapshot.sh snapshot mongo synthetic

# then for each arm of that backend:
docker compose ... down -v
docker compose ... up -d <arm services, WITHOUT adapter-submodel>
evaluation/compose/seed-snapshot.sh restore mongo synthetic
docker compose ... up -d <same command, now WITH adapter-submodel>
```

Starting the adapter **after** the restore is not optional: a restore through
the normal write path produces exactly the change-stream/WAL flood the
ordering note warns about.

Snapshots land in `evaluation/compose/.snapshots/` (or `$SNAPSHOT_DIR`) and are
gitignored. The name argument (`synthetic` above, default `writepath`) lets the
synthetic and the 40k snapshots coexist.

"Never in schema" holds only within one BaSyx Go version. A PostgreSQL dump
carries BaSyx Go's schema marker, and `restore postgres` refuses a dump whose
marker differs from the running database's, any `pg_restore` message, a
result that lacks a foreign key of the dump (read from its table of contents)
or holds one unvalidated, and a result whose row counts or schema fingerprint
differ from the dump's sidecar (`<name>.postgres.meta`, written by
`snapshot postgres`). `verify postgres <name>` runs the post-restore checks
alone; `meta postgres <name>` writes a sidecar for an existing dump from the
database it was just restored into. After a BaSyx Go
upgrade, migrate the dump as described in
`evaluation/docs/campaign-runbook.md` ("Migrating a PostgreSQL snapshot").

A logical dump rather than a data-directory copy on purpose: it is insensitive
to the configuration differences between the arms. Fallback if the restore
turns out too slow at 40k shells: copy the data directory with the container
stopped.

### Running the harness

`evaluation/writepath/` is the load generator: it drives repeated
submodel-element PATCHes against the **running** arm from the host (using the
CPU headroom the limits leave free) and reports client-observed p50/p95/p99
latency and sustained throughput per concurrency level. It never orchestrates
compose — bring the arm up as above first.

```bash
cd evaluation
WRITEPATH_CONFIG=mongo-c0 go test ./writepath/ -tags=integration -v -timeout 0
```

`WRITEPATH_CONFIG` is the arm label recorded in the result file and is
required (the test skips without it). Knobs, all optional:
`WRITEPATH_BASYX_URL` (default `http://localhost:8081`),
`WRITEPATH_CONCURRENCY` (default `1,2,5,10,20,50`), `WRITEPATH_OPS` (measured
ops per cell, default 1000), `WRITEPATH_WARMUP_OPS` (discarded per cell,
default 200), `WRITEPATH_WORKINGSET` (PATCH targets, default 100),
`WRITEPATH_OUT` (default `writepath/results/`). Running the test repeatedly
with the same `WRITEPATH_CONFIG` is the intended way to build up repeats of one
arm: each run writes its own file and the report aggregates them per label into
a median with a min–max range. `run-arm.sh` automates that via `REPEATS`
(default 5). A cheap smoke against mongo-C0 with the MiR100 seed:

```bash
WRITEPATH_CONFIG=mongo-c0-smoke WRITEPATH_OPS=200 WRITEPATH_WARMUP_OPS=50 \
WRITEPATH_CONCURRENCY=1,5 WRITEPATH_WORKINGSET=5 \
go test ./writepath/ -tags=integration -v
```

The test waits for the repository to be ready (shell count non-zero and
stable across two polls — the readiness gate after auto-ingest), discovers
top-level `Property` elements with numeric/boolean/string value types as
PATCH targets (other types, e.g. `xs:dateTime`, are skipped — the generator
cannot render lexically valid fresh values for them), runs the sweep, and writes
`<config>_<timestamp>.json` with the sweep table plus an empty
`amplification` slot that the amplification probe fills.

## The ordering run

A second evaluation on the same overlays, answering a different question: not
what the adapter costs the write path, but what dual-write publishing does to
event *ordering* and event *fidelity*.

The baseline is not written by this project. BaSyx Java ships it — the Kafka
and MQTT repository features write the element, read it back, and publish what
the read returned, all inside the request and with nothing spanning the write
and the publish. Measuring against shipped software rather than a baseline of
one's own construction is the whole point of the arrangement.

Unlike the write-path arms, the two publishers run **at the same time in one
stack**: BaSyx' feature is on *and* the adapter is running, driven by one load,
publishing to two different topics, scored against one change-stream ground
truth. That is what removes run-to-run variance from the comparison. The two
arms must not share a topic (the write-path arms deliberately do), so the
adapter is moved to `ordering-adapter` and BaSyx keeps its own default.

Only one BaSyx eventing feature at a time — stacking Kafka and MQTT decorators
would put two re-reads and two publishes into every request and shift exactly
the timing under measurement.

```bash
export ADAPTER_IMAGE_VERSION=$(git rev-parse --short HEAD)
docker compose \
  -f deploy/compose/docker-compose.yml \
  -f deploy/compose/docker-compose.adapter.mongo-kafka.yml \
  -f evaluation/compose/docker-compose.writepath.limits.yml \
  -f evaluation/compose/docker-compose.writepath.preimage-retention.yml \
  -f evaluation/compose/docker-compose.writepath.mongo-adapter.yml \
  -f evaluation/compose/docker-compose.writepath.mongo-c2b.yml \
  -f evaluation/compose/docker-compose.ordering.kafka.yml \
  --env-file deploy/compose/.env \
  --profile aas-java-mongo --profile kafka \
  up -d --build mongo aas-environment kafka mongo-preimage-retention adapter-submodel
```

For MQTT, swap `docker-compose.adapter.mongo-mqtt.yml` and
`docker-compose.ordering.mqtt.yml` in, and `--profile mqtt` for
`--profile kafka`.

**Dataset scale.** The command above boots on the small seed in
`deploy/compose/aasx/` — which the Java stack currently cannot start with
(duplicate submodel id), and which is not the run's scale anyway. For a
measurement run, append `docker-compose.writepath.dataset.yml` with
`WRITEPATH_DATASET_DIR` pointing at an **empty** directory, bring the stack up
*without* `adapter-submodel`, restore the backend snapshot
(`seed-snapshot.sh restore mongo synthetic`), and only then start
`adapter-submodel` — the same sequence `run-arm.sh` uses for the write-path
arms, and for the same reason: a restore through the live write path would
flood the change stream before the measurement starts. `ORDERING_SUBMODEL_ID`
is then mandatory (discovery is unusable at that scale).

Then drive the harness from the host:

```bash
cd evaluation
ORDERING_CONFIG=mongo-kafka go test ./ordering/ -tags=integration -v -timeout 0
```

The run label picks the transport by its suffix (`-kafka` / `-mqtt`), so a run
cannot be labelled for one broker while measuring the other. Knobs, all
optional: `ORDERING_BASYX_URL`, `ORDERING_MONGODB_URI`, `ORDERING_SUBMODEL_ID`
(required at dataset scale — discovery pages `GET /submodels`, which BaSyx Java
cannot serve over a large repository), `ORDERING_ELEMENT`,
`ORDERING_CONCURRENCY`, `ORDERING_OPS`, `ORDERING_GATE_OPS`, `ORDERING_SETTLE`,
`ORDERING_BASYX_TOPIC`, `ORDERING_ADAPTER_TOPIC`, `ORDERING_WORKLOAD`,
`ORDERING_SUBMODEL_BYTES`, `ORDERING_OUT`.

The harness creates its own probe Property (`OrderingProbe`, `xs:long`) on the
target submodel and has every session write *that one element*: contention is
the measurement, so a working set would spread the load and make even a broken
publisher look correct.

### Commit-to-broker latency

The same run also measures **how long the adapter itself takes**: the interval
between a commit landing in the database log and the corresponding event
reaching the broker. The write-path evaluation measures what the adapter *costs
BaSyx*; this measures what it *takes*, which is the obvious follow-up question
to "publication is off the request path now".

No extra harness — the ordering run already held both endpoints open at once and
correlated them by probe value, it just discarded the timestamps. Both stamps
are taken with `time.Now()` in the harness process, so the difference is free of
clock skew by construction. The database's own commit instant is recorded
alongside but never subtracted from a broker timestamp: those are two foreign
clocks. It bounds how far the figure under-reports instead — see
`ordering/latency.go`.

Negative samples are kept, not clamped. BaSyx publishes inside the request, so
its event can reach the broker before the commit is readable from the log at
all; clamping would erase exactly that.

`run-ordering.sh` is the executable protocol, the sibling of `run-arm.sh`:

```bash
evaluation/compose/run-ordering.sh mongo-kafka-c2b '<probe submodel id>'
```

Arms: `mongo-kafka-c2a` / `mongo-kafka-c2b` (pre-images off / on),
`mongo-mqtt-c2b`, `postgres-kafka`, `postgres-kafka-noindex` (content read live
instead of from the replica; the name is historical and kept so labels stay
comparable with earlier result sets). `REPEATS` defaults to 5 and the report gives
the median with a min–max range; a single run cannot separate a tail effect from
run-to-run noise.
On the PostgreSQL arms every repeat gets its own stack start (`STACK_PER_REPEAT=1`,
the default there): their latency varies per start in the replica's COMMIT, so
repeats on one stack would be one replicate. Each repeat also writes the replica's
`pg_stat_wal` delta beside its result (`wal-<i>.txt`).

### Addressing: workloads, the degraded arms, and what they are for

An event can carry the right value and still deliver it under the wrong idShort
path. The harness scores that as its own defect class, `Misaddressed`, counted
against `Checked` and kept apart from `Unverifiable` — the BaSyx MQTT arm puts
the element's address in the topic rather than the body, so its zero in that
column means *not measured*, not *none found*.

Reaching the defect needs a workload that touches identity at all. The default
value sweep writes one element that is never renamed and never removed:

```bash
ORDERING_WORKLOAD=rename ./run-ordering.sh postgres-kafka '<probe submodel id>'
ORDERING_WORKLOAD=delete ./run-ordering.sh postgres-kafka '<probe submodel id>'
```

`rename` writes into a collection and renames the collection under load;
`delete` writes to a disposable submodel of its own and then deletes it. Both
keep the run label distinct (`<arm>-<workload>`), because the aggregator groups
on the label alone and two workloads sharing one label would merge into a
single distribution.

The degraded arms exist so the harness's *detection power* can be shown rather
than assumed. Each pair differs in exactly one correctness mechanism:

| Pair | Correct | Degraded |
|---|---|---|
| PostgreSQL, log-fed replica | `postgres-kafka` | `postgres-kafka-noindex` |
| MongoDB, change-stream pre-images | `mongo-kafka-c2b` | `mongo-kafka-c2a` |

Run the same workload against both halves. With the mechanism on,
`Misaddressed` must be zero; with it off, clearly non-zero. **A harness
reporting the same numbers for both halves has not gained the sight this is
about — and a green run alone would look identical.** Neither degraded
configuration is an operating mode; the adapter logs a warning at startup when
content is read live, so a result file can be traced back to what produced it.

The PostgreSQL degraded arm is stricter than the adapter before the replica,
which overlaid a value-only change with the commit's own WAL value; it shows
the harness sees the defect, and a "before the fix" figure comes from earlier
result sets, never from this arm. On a delete workload it also shows the crash
loop: a commit whose submodel is gone cannot be read live, the engine stops and
the adapter restarts on the same commit.

#### The replica in the PostgreSQL arms

Every PostgreSQL arm that runs an adapter also starts `postgresql-replica`, a
dedicated PostgreSQL instance with the database's limits, and the
configuration-service run that migrates its database. The adapter seeds the
replica from an exported snapshot of the restored dataset before it streams —
about four minutes at 40k shells — and the run scripts wait for its
`postgres: replica ready` log line instead of a fixed sleep
(`REPLICA_READY_TIMEOUT`, default 1800 s). `down -v` resets the replica with
the rest of the stack, so every arm start pays one seed. The two instances
share the host disk; the write-path delta is therefore an upper bound for a
truly separated replica.

### The submodel-size axis

Stage 1 of the commit-to-broker measurement ran one submodel size (~8.8 kB).
This stage varies it, because the percentages drawn from a single size rest on
that one fixture and their generality is unknown. The dataset generator grows a
submodel with filler elements nested under a `Payload` collection
(`dataset.Params.TargetSubmodelBytes`); the ordering harness writes its probe
as a top-level Property, which is what makes the naive version of this
experiment a trap:

| Probe placement | What reconstructing the changed element reads | Size relevant? |
|---|---|---|
| MongoDB, either placement | the whole document (BaSyx Java rewrites it per PATCH) | yes, always |
| PostgreSQL, top-level probe | one row | no, by construction |
| PostgreSQL, nested probe (inside `Payload`) | the whole root-element subtree | yes |

So both placements are measured — the existing value sweep (top-level probe) and
`ORDERING_WORKLOAD=nested`, whose probe lives inside the dataset's `Payload`
container (`Payload.OrderingProbe`). Only measuring both can separate "the cost
scales with the root element" (PostgreSQL) from "the cost scales with the whole
submodel wherever the element sits" (MongoDB); one placement alone would report
the fixture's behaviour as a backend property.

**One snapshot and stack rebuild per size.** The run is seeded once per target
size and the database restored from that size's snapshot, so the size sweep is
one invocation of `run-ordering.sh` per size, each against its own
`SNAPSHOT_NAME` and with its own `SIZE_BYTES` (the byte count the seed was
generated at, passed on as `ORDERING_SUBMODEL_BYTES`) and `SIZE_LABEL` (the
run-label suffix, so the aggregator keeps the sizes apart):

```bash
# seed once per size (dataset seeding as in "Seeding the synthetic dataset",
# but with DATASET_TARGET_SUBMODEL_BYTES set), then snapshot each size:
evaluation/compose/seed-snapshot.sh wait
evaluation/compose/seed-snapshot.sh snapshot mongo synthetic-50k
# ... and per size, per arm:
SNAPSHOT_NAME=synthetic-50k SIZE_BYTES=50000 SIZE_LABEL=50k \
  evaluation/compose/run-ordering.sh mongo-kafka-c2b '<probe submodel id>'
SNAPSHOT_NAME=synthetic-50k SIZE_BYTES=50000 SIZE_LABEL=50k \
  ORDERING_WORKLOAD=nested \
  evaluation/compose/run-ordering.sh mongo-kafka-c2b '<probe submodel id>'
```

The report's *Submodel-size axis* table then lays the adapter arm's N=1 and N=10
p50 out per backend, transport and placement, with each row's ratio over the
smallest size of its group — the Stage-1 ~8.8 kB baseline when that run is
present. Groups are kept apart by transport, so an MQTT figure is never folded
into a Kafka ratio base. Sizes are recommended at ~8.8 kB (the generator
default, so a snapshot named `synthetic` serves as the baseline), ~50 kB and
~200 kB.

**Rule out the loopback artefact first.** The encoding benchmark showed a
`large-submodel` publish p50 of ~44 ms, suspected Nagle/delayed-ACK on the
loopback — at the large sizes that would masquerade as adapter cost. Before
reading any size effect, publish one small probe and one large one through the
ordering path and confirm the large one is not 44 ms slower for a reason that
reproduces with the encode-only benchmark. See `evaluation/docs/README.md`.

**Settle the repeat count against the observed dispersion.** Stage 1 saw the
MongoDB N=10 p50 vary 35.9–178.6 ms over five identical repeats. A size
comparison across that spread needs more than the default k=5, or it measures
noise; raise `REPEATS` for the size-axis runs and confirm the range of the
baseline size is small relative to the size deltas before reading the axis.

The sanity gate defaults to 1000 writes, not 100. At a defect rate around
0.5 % a 100-write gate misses the defect about 61 % of the time, and it did —
five consecutive gate runs passed over a live defect. `ORDERING_GATE_OPS` still
overrides it for bring-up, where the question is only whether anything arrives.

**MQTT figures are not comparable with Kafka ones.** Both arms publish to MQTT
at QoS 1 (BaSyx Java sets no QoS, so Paho's default of 1 applies, and the
ordering overlay pins the adapter to 1), acknowledged once the broker holds the
message; Kafka runs wait for `acks=all`. Compare arms within a transport, never
across. On MQTT, BaSyx also fails to send some publishes under load and only
logs it; the harness counts them per cell as `Rejected`.

Render the report from the curated results:

```bash
cd evaluation
ORDERING_REPORT_IN=../docs/latency-results \
ORDERING_REPORT_OUT=../docs/latency-results.md \
ORDERING_REPORT_DATASET="synthetic, 40000 shells (dataset seed 1)" \
  go test ./ordering/ -run TestRenderLatencyReport -v
```

`docs/latency-results.md` is generated and must not be hand-edited: a number
corrected there and not in the results would survive the next render.

### The sanity gate is not optional

Before the sweep, the harness runs a single-session cell. With one session
there is no race to lose, so every defect counter in every arm must be zero. If
any is not, the harness is measuring itself and the run aborts — no number from
the sweep would mean anything. Treat a failing gate as a harness bug, not as a
finding.

### Verifying the ordering arms

| Arm | Assertion |
|-----|-----------|
| BaSyx (Kafka) | a PATCH produces an `SME_UPDATED` on `submodel-events` |
| BaSyx (MQTT) | a PATCH produces the bare element JSON on `sm-repository/sm-repo/submodels/<b64url(id)>/submodelElements/<path>/updated`, at QoS 1, not retained (check with `mosquitto_sub -q 1 -F '%q %t'`: without `-q` the subscription is QoS 0 and every message shows QoS 0) — the harness derives that topic from the probe; `ORDERING_BASYX_TOPIC` overrides |
| Adapter | the same PATCH produces an `IDTAEventPayload` on `ordering-adapter` |
| Ground truth | `db.getSiblingDB("aas-env").getCollectionInfos({name:"submodel-repo"})` shows `changeStreamPreAndPostImages.enabled: true` (the harness sets it) |

Kafka topics must have exactly one partition — Kafka orders within a partition
only, so more than one would scatter the events and produce inversions no
publisher caused. `KAFKA_NUM_PARTITIONS: 1` in the broker overlay already gives
auto-created topics one, and the recorder checks rather than trusts it.

### Between configurations

Tear down with the same `-f` list, then `down -v`.

`-v` matters: neither database has a data volume, so their state is ephemeral —
but the **brokers' volumes are not**, and both survive a `down` without it:

- **Kafka topics.** A stale `submodel-events` topic makes the next arm's "did
  anything get published" check meaningless.
- **`mosquitto_data`.** Mosquitto persists retained messages there. Neither arm
  publishes its *events* retained — BaSyx' feature does not (observed), the
  adapter's publisher passes `retained=false` — so no stale event lands in a
  recorder directly. The adapter's **checkpoint** store does publish retained,
  by design, and that is the one that bites: survive the teardown and the next
  run's adapter resumes from the previous run's change-stream position, replays
  commits that predate the recorders, and every one of them scores as
  `Unexpected` on the adapter arm. The databases being wiped by the same `-v` is
  what makes that resume point meaningless as well as stale.

On MongoDB `-v` also guarantees no collection carries a
`changeStreamPreAndPostImages` flag left over from a C2b run (the adapter clears
it in C2a anyway — but the arms should not depend on that).

## Verifying an arm

No Go code decides whether these overlays are right, so `go test` proves nothing
here — each arm has to be brought up and observed.

1. `docker compose ... ps` — expected services healthy, unwanted ones absent.
2. Limits actually applied (a `deploy.resources` block silently does nothing
   without Swarm in some setups, so confirm rather than trust the YAML):
   ```bash
   docker inspect aas-environment --format '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}'
   ```
   4 CPU / 4 GiB reads as `4000000000 4294967296`.
3. Drive one write against the live API — `BasyxAPI.PatchElementValue` from
   `../matrix/basyx_api.go`, or an equivalent `curl`. Both runtimes serve the
   AAS API at the **root** (`/shells`, `/submodels`), not under `/api/v3.0`.
4. Then assert the arm's distinguishing property:

| Arm | Assertion |
|-----|-----------|
| mongo-C0 | consume `submodel-events` → no messages |
| mongo-C1 | `submodel-events` receives a BaSyx `SME_UPDATED`; no adapter container |
| mongo-C2a | `submodel-events` receives an adapter IDTA event; `db.getSiblingDB("config").system.preimages.countDocuments()` stays **0** |
| mongo-C2b | same, but the pre-image count **grows**; `getClusterParameter` reports `expireAfterSeconds: 3600` |
| postgres-C0 | `SHOW wal_level;` → `replica`; `SELECT * FROM pg_replication_slots` empty |
| postgres-C1 | `SHOW wal_level;` → `replica`; no slot; `submodel-events` receives a CloudEvent (`specversion` `1.0`, header `content-type: application/cloudevents+json`) for the write; `event_outbox` drains back to 0 rows; no adapter container |
| postgres-C2 | `SHOW wal_level;` → `logical`; a slot exists and events reach Kafka |

### mongo-C1 was the gate, and it passes

Whether BaSyx's Kafka repository feature exists in milestone-10 at all decided
whether the design spec's fairness clause was implementable. The wiki's
repository feature lists show only MQTT, so this was verified rather than
assumed — and it works. A PATCH setting `BatteryLevel` to `55.0` produced, on
`submodel-events`:

```json
{ "type" : "SME_UPDATED",
  "id" : "urn:submodel:mir100:001:operationaldata",
  "smElement" : { "modelType" : "Property", "value" : "55.0",
                  "valueType" : "xs:double", "idShort" : "BatteryLevel" },
  "smElementPath" : "BatteryLevel" }
```

Same broker, same topic (`submodel-events` is the feature's default *and* what
`adapter-submodel` uses), so C1 and C2 differ in when they publish, not in what
they publish over. The MQTT fallback is not needed.

Note the format differs — BaSyx emits its own `SM_*`/`SME_*` events, the
adapter emits `IDTAEventPayload`. That does not affect this evaluation, which
measures the *client's* write latency and never consumes the events, but the
amplification counters should not assume one schema.

## Verification results

All six arms were brought up and observed on 2026-07-15. Every limit in the
table above was confirmed applied via `docker inspect` (e.g. `aas-environment`
→ `4000000000 4294967296`), and each arm's distinguishing property held:
pre-images stayed at 0 in C2a and grew in C2b, C0 produced no topic at all, and
the PostgreSQL slot `aas_stream_adapter_submodel` (pgoutput) came up active in
C2 and absent in C0.

One caveat on postgres-C2: what was driven live is an **element-level** PATCH,
which produced a full IDTA event for `BatteryLevel`. The **submodel-level**
path (`SM_CREATED`/`SM_UPDATED`) is covered by integration tests rather than by
the bring-up. That distinction matters because a failure there does not crash —
it is caught and degrades to an id-only stub — so "events reach Kafka" cannot
tell a full submodel from a gutted one.

Two pre-existing defects surfaced during that bring-up, both unrelated to these
overlays and neither caused by them:

- **Duplicate seed ids** — `deploy/compose/aasx/` can hold two files declaring the same submodel
  id, so `aas-environment` crash-loops and the MongoDB stack does not start.
  **The Mongo arms cannot run until this is fixed.** It was worked around
  locally (moving `event-subscriptions.json` aside) to verify the overlays.
- **NULL `category`** — the PostgreSQL submodel adapter crashed on it,
  taking the WAL stream down on the first PATCH. Fixed in this branch, since
  postgres-C2 is unverifiable without it.

## Known snags

- **Port conflicts.** Other projects on this host (e.g. `soofi-agent`) bind
  8081 / 27017 / 9093. Check `docker ps` before bringing an arm up.
- **Seeding cost.** Neither database has a data volume, so the ~40k-shell
  dataset is discarded on every `down -v` (see "Seed once per backend, not
  once per arm" above). Use `seed-snapshot.sh` to seed once per backend and
  replay the dump into each arm rather than re-seeding six times.
