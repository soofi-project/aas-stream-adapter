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
   snapshot, start the adapter, then **run the sweep twice and keep the
   second**:

   ```bash
   WRITEPATH_CONFIG=mongo-c2b-warmup ... go test ./writepath/ -tags=integration -timeout 0   # discard
   WRITEPATH_CONFIG=mongo-c2b        ... go test ./writepath/ -tags=integration -timeout 0   # keep
   ```

   with `WRITEPATH_TARGETS=/path/targets.json`,
   `WRITEPATH_PREIMAGE_RETENTION_SEC=3600`, and the probe DSN for the backend
   (`WRITEPATH_MONGODB_URI` or `WRITEPATH_POSTGRES_DSN`). Defaults are kept
   for everything else: `WRITEPATH_CONCURRENCY=1,2,5,10,20,50`,
   `WRITEPATH_OPS=1000`, `WRITEPATH_WARMUP_OPS=200`, `WRITEPATH_WORKINGSET=100`.

4. **Render:** copy the kept result JSONs into `writepath-results/`, then

   ```bash
   WRITEPATH_REPORT_IN=../docs/writepath-results \
   WRITEPATH_REPORT_OUT=../docs/writepath-results.md \
   WRITEPATH_REPORT_DATASET="..." WRITEPATH_REPORT_ADAPTER_COMMIT="$(git rev-parse --short HEAD)" \
   WRITEPATH_REPORT_NOTES="$(cat notes.md)" \
     go test ./writepath/ -run TestRenderCuratedReport -v
   ```

### Two things that are not optional

**Discard a full sweep per arm.** The first sweep after a container start is
not steady state — repeated runs of the same configuration differed by a
factor of 2.3 in throughput before converging to ±1.3%. Skipping this measures
JVM warmth instead of the effect.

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
