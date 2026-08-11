# Evaluation docs

Paper-input writeups produced by the evaluation runs, starting with the
FINDINGS.md-style edge-case catalogue on element granularity and
registration semantics.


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

Read the resulting deltas against the ranges: dispersion is not uniform, and
`mongo-c2b` in particular spans ~30% of its median at N=10 and N=20. A
few-percent delta against a spread that wide is only believable if its sign
holds across all six concurrency levels.

One caveat before publishing a range as "run-to-run noise": nothing is
restored between repeats and pre-image retention is 3600 s, so on `mongo-c2b`
repeat *k* runs against a pre-image collection holding *k−1* sweeps' worth of
accumulated pre-images. Look at the per-repeat series first — if it trends
monotonically rather than scattering, the min–max is a drift range and the
median is biased toward the middle of the drift. Lowering
`WRITEPATH_PREIMAGE_RETENTION_SEC` toward the sweep duration is the lever.
Checked for the current run: the series scatters as the collection grows from
7,200 to 36,000 documents, so the range is genuine dispersion.

**Quote `C2a-C1`, not `C2b-C1`, for the mechanism.** The evaluation's question
is what publishing out of band rather than inside the request costs the
client. `C2a-C1` answers exactly that and is a win at every level. `C2b-C1`
adds the pre-image write on top, and since that write costs throughput, the
combined delta changes sign between concurrency levels — it is reported, but
it is two effects at once, not a headline.

**Supply the targets, do not discover them.** BaSyx Java cannot serve
`GET /submodels` at 240k submodels. `CrudSubmodelRepository.getAllSubmodels(PaginationInfo)`
calls `findAll()` and materialises the result twice — into a `List` and again
into a sorted `TreeMap` — before the limit is applied in memory, so even
`limit=1` never returns and the JVM is eventually killed. It sits in the
backend-agnostic layer, so this is not a MongoDB-backend issue: the
`semanticId`-filtered overload *does* push `$match`/`$sort`/`$limit` down to the
database. The unoptimised path is the one that returns everything. Addressing a
submodel by id is unaffected (146 ms), so the write path itself stays
measurable.
