# Evaluation docs

Writeups produced by the evaluation runs, starting with the
FINDINGS.md-style edge-case catalogue on element granularity and
registration semantics.

Recorded logs and run notes name machine-local directories (snapshots, run
folders, worktrees) as `<workdir>/…`; the prefix was replaced before
publication, and ticket references in quoted commit subjects were removed.
Nothing else in the records changed.

Commit IDs in the records refer to the repository before publication; the
published history has new IDs. Each cited ID is published as a ref of its
own, which resolves it to the published commit:

```sh
git fetch origin 'refs/pre-publication/*:refs/pre-publication/*'
git show --stat refs/pre-publication/8b77ce4
```

The measured campaigns are also tagged (`eval-*`).

[`measurement-validity.md`](measurement-validity.md) is the ledger over every
result set: which commit produced it and whether later adapter changes
invalidate it.

[`matrix-bridge-mqtt-results.md`](matrix-bridge-mqtt-results.md) is the addendum
to campaign `eval-2026-12-15`: the bridge's S1–S9 matrix over MQTT on both
backends (tag `eval-2026-12-15-bridge-mqtt`).

[`matrix-transports-results.md`](matrix-transports-results.md) is the second
addendum: every matrix cell over every transport each publisher supports, and
the observable cell on MongoDB (tag `eval-2026-12-15-matrix-transports`).

[`go-outbox-content-results.md`](go-outbox-content-results.md) is the addendum
to campaign `eval-2026-12-m17`: what BaSyx Go's outbox events carry for nine
element, submodel and shell operations.

[`delivery-transports-outage-results.md`](delivery-transports-outage-results.md)
is the addendum to campaign `eval-2026-12-m17`: the adapter's delivery under load
over NATS (MongoDB) and MQTT (PostgreSQL), and under a broker outage and a hard
crash.

The curated result sets come from two campaigns with the same adapter and bridge
code: the MongoDB sets from `eval-2026-12-m17` (`8b77ce4`, BaSyx Java
2.0.0-milestone-17), the PostgreSQL sets from `eval-2026-12-15` (`401bae7`,
BaSyx Go 1.1.6). [`campaign-runbook.md`](campaign-runbook.md) holds both
manifests.

[`basyx-java-linger-control-results.md`](basyx-java-linger-control-results.md)
is an explanatory control beside campaign `eval-2026-12-m17`, not campaign
data: BaSyx Java milestone-17's Kafka producer with `linger.ms` 5 (as shipped)
against 0, on the ordering arm `mongo-kafka-c2b` at N=1 and N=10.


## Payload-encoding benchmark

`encoding-results.md` is the report; `encoding-results/` holds the result JSONs
it is rendered from. Both are regenerated, not hand-edited — `encoding-results.md`
is overwritten on every render.

It covers three metrics: wire size, encode/decode cost, and producer-to-broker
publish latency. They come from two entry points, so a directory holds two
kinds of file — size + throughput, and size + latency — and the aggregator
joins them. The aggregator refuses a directory whose runs disagree on a wire
size, so one directory holds one encoder revision. `encoding-results/` is the
current set (2026-12-07, campaign `eval-2026-12-15`, all four encodings, with publish-latency rows; it replaced the 2026-11-16 set, whose wire sizes are identical).
`encoding-results-20260811.md` / `encoding-results-20260811/` is the earlier
revision (`json` and `json+blob` only), kept as the earlier encoder
revision; it is rendered with its own notes file
(`encoding-results-20260811-notes.md`) and is not comparable cell by cell.

### Reproducing a run

Prerequisites for the latency half: Docker. The size/throughput half needs
nothing.

`BENCH_OUT` and `BENCH_REPORT_IN`/`OUT` are resolved relative to the **package**
directory, where `go test` runs — hence the `../` in every path below.

```bash
cd evaluation

# micro-benchmarks (no Docker), 5 repeats
for i in 1 2 3 4 5; do
  BENCH_OUT=../docs/encoding-results go test ./benchmark/ -run=TestEncodingComparison -count=1
done

# publish latency against Kafka (Docker), 5 repeats, ~65 s each.
# The committed set is ten runs: this loop was run twice, as two independent
# sets — see "k = 5 per set" below.
for i in 1 2 3 4 5; do
  BENCH_RUN=1 TESTCONTAINERS_RYUK_DISABLED=true BENCH_OUT=../docs/encoding-results \
    go test ./benchmark/ -tags=integration -run=TestPublishLatency -count=1 -v
done

# render
BENCH_REPORT_IN=../docs/encoding-results BENCH_REPORT_OUT=../docs/encoding-results.md \
  BENCH_REPORT_COMMIT="$(git rev-parse --short HEAD)" \
  BENCH_REPORT_NOTES="$(cat docs/encoding-results-notes.md)" \
  go test ./benchmark/ -run=TestRenderCuratedReport -count=1 -v
```

Note the two different prefixes on the same line: `BENCH_REPORT_*` paths are
read by the test and resolve against the **package** directory (`../docs/...`),
while the `cat` runs in the shell and resolves against `evaluation/`
(`docs/...`). Getting the `cat` wrong is quiet — the shell substitutes an empty
string and the report renders without its caveats.

`encoding-results-notes.md` is the interpretation the report carries at the
end. It is kept as a file because the report is overwritten on every render:
regenerating without it silently drops the caveats from the published report
cites, leaving the tables looking more conclusive than they are.

`BENCH_WARMUP` (default 50) and `BENCH_OPS` (default 500) set the discarded and
measured publish counts per cell. On Rancher Desktop / WSL, where the
Testcontainers ryuk reaper fails to start, set `TESTCONTAINERS_RYUK_DISABLED=true`.

### Four things that are not optional

**`BENCH_RUN=1`.** `TestPublishLatency` skips without it, and a skip reports
`PASS`. Copying a run command that omits it is exactly how this benchmark went
unrun long enough for the docs to list a metric no result file carried.

**k = 5 per set, and a second set to confirm.** The size figures are
deterministic to the byte, but the `ns_per_op` timings scatter 10–49 % between
runs of the same benchmark, and publish latency carries network and broker ack
on top. One sweep per arm is not reportable — that lesson already cost the
write-path evaluation two published conclusions. Here five runs were not enough
either: the effect on `medium-submodel` was present in all five, but an effect
on one of three fixtures is not separable from a chance finding, so a second
independent set of five was run to test it. A confirmation set is not the same
as a larger k — it tests a hypothesis it did not itself generate.

**Interleave the modes; do not measure them arm after arm.** The loop used to
be `for fixture { for mode }`, which puts `json` first every time, so any drift
over the run — broker warm-up, host load — lands systematically on `json+blob`.
The measured effect is a few percent, which is exactly the size a systematic
order effect can manufacture; the interleaving is what makes the difference
readable at all. Both modes now publish inside the same iteration, with the
order alternating on odd iterations. Check it worked by reading the
publish-latency ratio table for `small-property`, where no effect is expected:
its per-run ratios should scatter around 1.0 with the sign flipping.

**Sanity-check the absolute latencies before reading the ratio.** A null result
was the expected outcome here, and an expected result does not get questioned —
which is how a missing `BatchSize: 1` on the benchmark's Kafka writer nearly
shipped: under the kafka-go defaults every publish waits out a 1 s client-side
batch timer, identically in both modes, producing the expected conclusion for a
reason that has nothing to do with the wire format. If the p50s are near a round
number, suspect a timer. The same trap caught the interpretation as well — see
`encoding-results-notes.md`.

Known artifact: `large-submodel` sits at p50 ≈ 44 ms against 0.6 ms for
`medium`, stable to ±0.1 % across runs. That is a client/loopback stack effect
(most likely Nagle against the 40 ms delayed ACK — unverified), not a broker or
encoding cost. Do not quote it as an absolute. Nor read its ratio of
`1.000 [0.999–1.003]` as agreement between the modes: `large` is the fixture
where the producer-side effect should be *largest* (+54 µs encode difference),
and the 40 ms constant buries it in both arms alike. That row is saturation, and
it looks like the most convincing null in the table. Explaining it would mean
measuring a fixture series around the TCP MSS boundary.

## Write-path benchmark

`writepath-results.md` is the report; `writepath-results/` holds the curated
result JSONs it is rendered from. Both are regenerated, not hand-edited —
`writepath-results.md` is overwritten on every render.

### Reproducing a run

Prerequisites: Docker, the compose arms of `../compose/` (see its README for
the bring-up commands and the three things that bite).

1. **Seed once per backend.** Bring the base arm up *without*
   `adapter-submodel`, seed, snapshot:

   ```bash
   cd evaluation
   DATASET_SHELLS=40000 DATASET_WORKERS=12 \
     go test ./dataset/ -tags=integration -run TestSeedSyntheticDataset -v -timeout 0
   ../evaluation/compose/seed-snapshot.sh snapshot mongo synthetic
   ```

   Add `DATASET_BASYX_URL=http://localhost:8091` for the BaSyx Go arms, and
   snapshot `postgres` instead of `mongo`.

2. **Emit the working set.** The harness cannot discover it at this scale (see
   below), but generation is deterministic, so the targets follow from the
   same parameters:

   ```bash
   DATASET_SHELLS=40000 DATASET_TARGETS_OUT=/path/targets.json \
     go test ./dataset/ -tags=integration -run TestWriteSyntheticTargets -v
   ```

3. **Per arm:** `down -v`, bring the arm up without the adapter, restore the
   snapshot, start the adapter, then **discard one sweep and keep the next
   k**:

   ```bash
   WRITEPATH_CONFIG=mongo-c2b-warmup ... go test ./writepath/ -tags=integration -timeout 0   # discard
   for i in 1 2 3 4 5; do                                                                    # keep all 5
     WRITEPATH_CONFIG=mongo-c2b      ... go test ./writepath/ -tags=integration -timeout 0
   done
   ```

   `run-arm.sh` does this for you; `REPEATS` (default 5) is k. Each repeat
   writes its own file under the same arm label and the aggregator groups them.

   with `WRITEPATH_TARGETS=/path/targets.json`,
   `WRITEPATH_PREIMAGE_RETENTION_SEC=3600`, and the probe DSN for the backend
   (`WRITEPATH_MONGODB_URI` or `WRITEPATH_POSTGRES_DSN`). Defaults are kept
   for everything else: `WRITEPATH_CONCURRENCY=1,2,5,10,20,50`,
   `WRITEPATH_OPS=1000`, `WRITEPATH_WARMUP_OPS=200`, `WRITEPATH_WORKINGSET=100`.

4. **Render:** copy **all** kept result JSONs into `writepath-results/` —
   every repeat of every arm, not one per arm — then

   ```bash
   WRITEPATH_REPORT_IN=../docs/writepath-results \
   WRITEPATH_REPORT_OUT=../docs/writepath-results.md \
   WRITEPATH_REPORT_DATASET="..." WRITEPATH_REPORT_ADAPTER_COMMIT="$(git rev-parse --short HEAD)" \
   WRITEPATH_REPORT_NOTES="$(cat notes.md)" \
     go test ./writepath/ -run TestRenderCuratedReport -v
   ```

### Three things that are not optional

**Discard a full sweep per arm.** The first sweep after a container start is
not steady state — repeated runs of the same configuration differed by a
factor of 2.3 in throughput before converging to ±1.3%. Skipping this measures
JVM warmth instead of the effect.

**Repeat the measured sweep (k ≥ 3, preferably 5).** p50 and sustained
throughput are stable enough to read from one sweep, but the tails are not.
This is not a theoretical concern: the published results were once a single
sweep per arm, and re-running them with k = 5 changed two conclusions. The
pre-image feature went from "free in latency" to a consistent throughput cost
at every concurrency level, and PostgreSQL's `C2-C0` went from "within ±2%,
negligible" to a monotonically growing penalty. Both were invisible at k = 1
because the effect was smaller than the run-to-run spread.

The repeats run back to back after the discarded sweep, on the same warm
process and without restoring in between, so what they capture is run-to-run
variance. The report then shows the median per cell with the min–max range,
and computes every delta from medians. A sweep is ~25 s, so k = 5 across six
arms costs ~25 minutes when the snapshots already exist.

Read the resulting deltas against the ranges: dispersion is not uniform. In
the 2026-09-09 set `mongo-c2b` spanned ~30% of its median at N=10 and N=20, in
the current set (2026-12-12, campaign `eval-2026-12-m17`) at most 9% in p50 (8.7% at
N=1, 8.6% at N=50), while `postgres-c2` spans 97% at N=5. A few-percent delta against a wide spread is only believable if its sign
holds across all six concurrency levels.

One caveat before publishing a range as "run-to-run noise": nothing is
restored between repeats and pre-image retention is 3600 s, so on `mongo-c2b`
repeat *k* runs against a pre-image collection holding *k−1* sweeps' worth of
accumulated pre-images. Look at the per-repeat series first — if it trends
monotonically rather than scattering, the min–max is a drift range and the
median is biased toward the middle of the drift. Lowering
`WRITEPATH_PREIMAGE_RETENTION_SEC` toward the sweep duration is the lever.
Checked for the current set (campaign `eval-2026-12-m17`): the series does not
trend monotonically as the collection grows from 7,200 documents before the
first measured repeat to 43,200 after the fifth, so the range is genuine
dispersion.

**Quote `C2a-C1`, not `C2b-C1`, for the mechanism.** The evaluation's question
is what publishing out of band rather than inside the request costs the
client. `C2a-C1` answers exactly that and is a win at every level. `C2b-C1`
adds the pre-image write on top, so it is two effects at once. In the current
set it is a win at every level as well, because `C2b-C2a` stays within the
spread, but on the 2026-12-07 set the combined delta changed sign between
concurrency levels. Report it, but do not make it the headline.

**Supply the targets, do not discover them.** BaSyx Java 2.0.0-milestone-10
could not serve `GET /submodels` at 240k submodels (milestone-10 source, not
re-checked on milestone-17). `CrudSubmodelRepository.getAllSubmodels(PaginationInfo)`
calls `findAll()` and materialises the result twice — into a `List` and again
into a sorted `TreeMap` — before the limit is applied in memory, so even
`limit=1` never returns and the JVM is eventually killed. It sits in the
backend-agnostic layer, so this is not a MongoDB-backend issue: the
`semanticId`-filtered overload *does* push `$match`/`$sort`/`$limit` down to the
database. The unoptimised path is the one that returns everything. Addressing a
submodel by id is unaffected (146 ms), so the write path itself stays
measurable.
