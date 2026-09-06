# Commit-to-broker event latency

**Generated — do not hand-edit.** Rendered by `ordering.RenderLatencyReport` via `TestRenderLatencyReport`.

## What is measured

The write-path evaluation measures what the adapter *costs BaSyx*. This measures what the adapter itself *takes*: the interval between a commit landing in the database log and the corresponding event reaching the broker. Taking publication off the request path is only worth having if what replaces it arrives in time, and that is the question the defect counters do not answer.

Concretely: **broker arrival minus arrival at a minimal independent reader of the database log**, both stamped with `time.Now()` in the harness process. Both readers live in that one process, so the difference is free of clock skew by construction. The database's own commit timestamp is *not* subtracted from a broker-side one: those are two foreign clocks and nothing reconciles them.

### Three limits, stated up front

1. **It under-reports.** The ground-truth reader has its own delay between the commit and its receipt of the log record, and that delay is subtracted out of every sample. `Reader lag` bounds it — the gap between host receipt and the database's own commit instant — but that gap also contains the host-to-database clock offset and cannot be separated from it, so it is a bound and not a correction.
2. **Negative samples are real, not noise.** BaSyx' repository features publish inside the request, so an event can reach the broker before the commit is readable from the log at all. Samples are kept signed; clamping at zero would erase exactly the in-request publisher's head start, which is a finding and not an artefact.
3. **Ack semantics differ by transport.** MQTT runs are pinned to QoS 0 to match what BaSyx Java publishes at, and QoS 0 returns on handoff rather than on ack. A Kafka figure and an MQTT figure are therefore not the same quantity, and the comparison to draw is between arms within a transport, never across transports.

### Which cell compares the arms

**N=1 is the comparison.** There both arms deliver every committed value, so the two percentile columns describe the same population and the difference between them is the mechanism — what it costs to publish from the log rather than from inside the request.

**At N=10 only the adapter's figure is interpretable.** The in-request arm loses most of its events there, so its distribution is over survivors — and the survivors are not a random sample. A re-read publisher publishes whatever the read returned, which is the value of whichever write committed last before that read; the events that survive are therefore systematically the ones whose commit was most recent, i.e. the fast ones. Its N=10 latency is biased low by an amount the data cannot recover. Read that row as *behaviour under load for the arm that delivered everything*, not as a comparison.

### What is not measured

The decomposition below is the adapter's own *pipeline* time — what a change costs once its log record is in hand — and it does not include the wait between the commit and the adapter pulling the record from the log. That wait is upstream of the spans (in the database log the source pulls from, which the adapter does not control), so the end-to-end figure above and the sum of the spans can differ by exactly that upstream delay. The spans are also host-clock time *inside the adapter container*; the end-to-end figures are host-clock time in the harness process, so the two are compared by shape, not subtracted.

## Run constants

| Constant | Value |
|---|---|
| Dataset | synthetic, 40000 shells / 240000 submodels (seed-snapshot 'synthetic'), probe element OrderingProbe (xs:long) on urn:synthetic:writepath:submodel:000009:00 |
| Submodel size | ~8.8 kB p50 (generator default; the size axis is tracked separately) |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java | 2.0.0-milestone-10 |
| BaSyx Go | 1.0.0-rc.6 |
| Adapter commit | d447314 |

## mongo-kafka-c2a (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.6 ms (1.4–1.7) | 3.4 ms (3.4–5.4) | 6.4 ms (6.1–7.5) | 4 | 0 | 3.8 ms (3.6–3.8) |
| 1 | basyx | 5 | 2500 | 1.0 ms (0.5–1.5) | 2.7 ms (2.3–4.9) | 5.5 ms (4.7–7.3) | 9 | 0 | 3.8 ms (3.6–3.8) |
| 10 | adapter | 5 | 128 | 7.9 ms (4.9–9.6) | 110.4 ms (24.5–176.1) | 126.7 ms (40.5–176.1) | 2 | 2372 | 8.7 ms (8.6–8.9) |
| 10 | basyx | 5 | 730 | -5.9 ms (-6.3–-4.9) | -2.3 ms (-3.1–0.0) | 1.0 ms (-1.6–42.1) | 716 | 1770 | 8.7 ms (8.6–8.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.9% (1.8–2.2%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 56.9% (51.4–58.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.2%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 23.4% (22.3–26.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.3% (16.9–20.0%) |
| **pipeline** | 2500 | 1.8 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.8 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.3%) |
| reconstruct | 2500 | 1.1 ms (1.0–1.3) | 54.3% (47.7–54.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 3.3% (3.0–5.8%) |
| publish | 2500 | 0.5 ms (0.4–0.7) | 21.5% (21.0–23.5%) |
| store | 2500 | 0.4 ms (0.4–0.6) | 20.0% (19.1–21.7%) |
| **pipeline** | 2500 | 2.2 ms (1.9–3.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.2 ms of end-to-end p50 7.9 ms — the decomposition accounts for about 28% of the measured latency; the remaining 5.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.5 ms (1.4–1.8) | 3.5 ms (3.0–3.6) | 5.9 ms (5.7–6.2) | 1 | 0 | 3.7 ms (3.6–3.7) |
| 1 | basyx | 5 | 2500 | 1.0 ms (0.5–1.6) | 2.9 ms (2.4–3.3) | 5.3 ms (4.3–5.7) | 1 | 0 | 3.7 ms (3.6–3.7) |
| 10 | adapter | 5 | 2500 | 132.2 ms (49.0–174.2) | 170.6 ms (79.7–217.9) | 171.5 ms (88.2–223.4) | 0 | 0 | 8.7 ms (8.4–9.9) |
| 10 | basyx | 5 | 773 | -5.8 ms (-7.1–-5.0) | -2.6 ms (-4.2–18.9) | 1.2 ms (-1.9–49.3) | 746 | 1727 | 8.7 ms (8.4–9.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.1% (1.9–2.2%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 57.0% (50.6–58.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.2%) |
| publish | 2500 | 0.4 ms (0.4–0.5) | 23.7% (22.6–27.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.2% (17.0–20.0%) |
| **pipeline** | 2500 | 1.7 ms (1.6–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 1.5 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 1.1 ms (1.0–1.4) | 55.3% (45.2–56.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.5% (2.1–7.4%) |
| publish | 2500 | 0.5 ms (0.4–0.8) | 21.9% (21.2–23.6%) |
| store | 2500 | 0.4 ms (0.3–0.7) | 19.3% (18.6–22.6%) |
| **pipeline** | 2500 | 2.2 ms (1.9–3.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.2 ms of end-to-end p50 132.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 130.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-bridge (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.6 ms (1.6–2.0) | 4.0 ms (2.7–5.1) | 6.9 ms (5.1–7.3) | 2 | 0 | 4.4 ms (4.2–4.6) |
| 1 | basyx | 5 | 2500 | 1.0 ms (0.7–1.9) | 3.3 ms (1.6–4.5) | 6.2 ms (4.4–7.1) | 4 | 0 | 4.4 ms (4.2–4.6) |
| 1 | bridge | 5 | 2500 | 2.0 ms (1.9–2.4) | 4.4 ms (3.0–5.7) | 7.6 ms (5.1–8.2) | 0 | 0 | 4.4 ms (4.2–4.6) |
| 10 | adapter | 5 | 2500 | 46.5 ms (35.9–205.2) | 74.2 ms (57.5–371.2) | 77.1 ms (59.7–376.2) | 0 | 0 | 12.8 ms (12.4–13.9) |
| 10 | basyx | 5 | 535 | -8.9 ms (-9.5–-7.9) | -3.9 ms (-5.1–44.3) | -2.1 ms (-4.1–47.6) | 509 | 1965 | 12.8 ms (12.4–13.9) |
| 10 | bridge | 5 | 2500 | 59.8 ms (39.2–199.0) | 73.7 ms (49.6–389.5) | 78.7 ms (51.1–393.6) | 0 | 0 | 12.8 ms (12.4–13.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 2.0% (1.8–2.0%) |
| reconstruct | 2500 | 1.0 ms (0.9–1.1) | 56.1% (52.3–56.7%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.4–0.6) | 24.3% (23.5–26.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.7% (17.7–19.0%) |
| **pipeline** | 2500 | 1.9 ms (1.8–2.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.9 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=1: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.4% (1.2–1.4%) |
| reconstruct | 2500 | 1.2 ms (1.1–1.3) | 55.6% (49.4–56.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.6% (2.3–6.6%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 21.5% (21.4–22.4%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 19.3% (18.4–20.4%) |
| **pipeline** | 2500 | 2.3 ms (2.2–2.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.3 ms of end-to-end p50 46.5 ms — the decomposition accounts for about 5% of the measured latency; the remaining 44.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Bridge pipeline decomposition for N=10: **not recorded** — the bridge's span stream was not readable (container log or EVENT_METRICS).

## postgres-kafka (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 229.8 ms (154.5–400.6) | 374.5 ms (288.1–780.2) | 382.4 ms (290.0–782.7) | 0 | 0 | 2.2 ms (2.1–2.3) |
| 10 | adapter | 5 | 2500 | 819.9 ms (747.6–871.1) | 1066.9 ms (1037.8–1158.5) | 1084.1 ms (1064.7–1196.5) | 0 | 0 | 2.6 ms (2.6–2.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.8) | 13.2% (10.4–13.3%) |
| handoff | 2500 | 4.3 ms (4.1–5.0) | 71.9% (70.0–73.0%) |
| publish | 2500 | 0.5 ms (0.5–0.7) | 9.1% (8.8–10.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.1% (5.8–6.7%) |
| **pipeline** | 2500 | 5.9 ms (5.7–6.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.9 ms of end-to-end p50 229.8 ms — the decomposition accounts for about 3% of the measured latency; the remaining 223.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.7 ms (0.7–0.8) | 12.7% (12.3–13.0%) |
| handoff | 2500 | 4.5 ms (4.4–4.7) | 72.4% (69.4–74.1%) |
| publish | 2500 | 0.5 ms (0.5–0.7) | 8.9% (8.3–11.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.8% (5.3–7.2%) |
| **pipeline** | 2500 | 6.2 ms (6.1–6.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.2 ms of end-to-end p50 819.9 ms — the decomposition accounts for about 1% of the measured latency; the remaining 813.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## Notes

500 ops per cell, 100-op sanity gate, 15 s settle, concurrency 1 and 10, REPEATS=5 via evaluation/compose/run-ordering.sh, each arm run on its own with no other stack on the host. The probe is a single element of a single submodel, so every event passes through one serial pipeline — the N=10 figures are a single-shard drain, not a per-event cost.

The PostgreSQL figures are set by a deliberately provoked condition and are not a general performance statement. The source keeps an on-disk identity index whose write is made durable once per source transaction, on the pipeline's own goroutine; the sweep drives commits past the rate that fsync sustains, so the latency reported here is queue depth against that ceiling. In this run the index lives on a named volume (adapter-identity-postgres:/data), and the numbers are unchanged from the prior run with the index on the container's writable layer (handoff 4.3 ms p50 then and now): on this host the named volume and the overlay filesystem sit on the same virtual disk, so the fsync cost is the disk, not the filesystem layer. A tmpfs control run (index on, fsync effectively free) drops the same arm to ~1.5 ms p50 pipeline — bbolt's own work is the residual, not the storage path. The per-commit pipeline sum, not the latency p50, is the figure that describes the adapter; the latency p50 describes this workload against this storage path.

The mongo-kafka-c2b-bridge run adds cmd/bridge (the BasicEventElement-driven router) as a third, simultaneous arm alongside basyx and adapter, comparing all three against one shared load on the same 40k-shell/240k-submodel dataset. The harness registers a single BasicEventElement on the probe submodel's element and only that element is routed. All 5 repeats were clean on both the adapter and bridge arms: zero lost/stale/unexpected/skipped events, zero misaddressed, zero inversions. At N=1 the bridge's per-repeat p50 (1.9-2.4 ms, median 2.0 ms) runs consistently a few tenths of a millisecond above the adapter's (1.6-2.0 ms, median 1.6 ms) across all 5 repeats — a small, repeatable cost attributable to the routing-index lookup the adapter's own path does not do. At N=10 the two arms' per-repeat p50s interleave with no consistent direction (bridge higher in 3 of 5 repeats, lower in 2 of 5; medians 59.8 ms vs 46.5 ms, but both ranges span roughly 36-205 ms across repeats), so the N=10 difference is within run-to-run noise rather than a measured effect. The bridge's own span decomposition was unavailable (span stream not readable from EVENT_METRICS/container log) so only the adapter's pipeline decomposition is shown for this arm. Before the measured repeats began, the bridge performed one unmeasured, one-time full-repository BasicEventElement scan of the 40k-shell/240k-submodel dataset (0 pre-existing registrations found) that took 82.8 s (2026-09-06T08:59:58.03Z start to 09:01:20.85Z 'route: index built from scan') — this is a fixed startup cost of the router's live index, not part of any measured latency figure, and would recur on every bridge restart against a repository this size.
