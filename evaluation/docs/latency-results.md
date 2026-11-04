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
| Submodel size | ~8.8 kB p50 (generator default; the per-run sizes of a sweep are recorded in each result file and rendered by the size-axis table) |
| Container limits | BaSyx 4 CPU / 4 GiB, database 4 CPU / 8 GiB, Kafka 2 CPU / 2 GiB, adapter 2 CPU / 1 GiB |
| BaSyx Java | 2.0.0-milestone-10 |
| BaSyx Go | 1.0.0-rc.6 |
| Adapter commit | d447314 (MongoDB arms), d3f9bd1 (PostgreSQL arms); both have source tree fdb7700 |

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

## mongo-kafka-c2b-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 3205.1 ms (3050.2–3314.6) | 5563.7 ms (5021.3–5744.8) | 5775.3 ms (5202.8–5957.4) | 0 | 0 | 40.0 ms (9.6–210.0) |
| 1 | basyx | 5 | 2500 | -34.1 ms (-204.7–-1.7) | -12.9 ms (-31.7–1.6) | -3.2 ms (-6.4–2.3) | 2305 | 0 | 40.0 ms (9.6–210.0) |
| 10 | adapter | 5 | 2500 | 3077.1 ms (3056.8–3172.8) | 5627.6 ms (5596.3–5724.6) | 5867.6 ms (5839.9–5928.9) | 0 | 0 | 1774.1 ms (1748.9–1812.0) |
| 10 | basyx | 5 | 729 | -1899.0 ms (-1964.7–-1747.3) | -253.8 ms (-287.2–-248.8) | -87.9 ms (-148.5–-47.9) | 725 | 1771 | 1774.1 ms (1748.9–1812.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.0% (1.0–1.0%) |
| reconstruct | 2500 | 17.4 ms (17.3–18.7) | 93.3% (91.9–93.5%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.5–0.8) | 3.3% (3.2–4.2%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.3% (2.2–2.9%) |
| **pipeline** | 2500 | 18.7 ms (18.5–20.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 18.7 ms of end-to-end p50 3205.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3186.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.0% (0.9–1.0%) |
| reconstruct | 2500 | 17.3 ms (17.1–17.8) | 92.9% (92.3–93.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.7) | 3.6% (3.5–4.1%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.4% (2.4–2.7%) |
| **pipeline** | 2500 | 18.5 ms (18.3–19.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 18.5 ms of end-to-end p50 3077.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3058.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-200k-bigbatch (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 2963.3 ms (2926.1–3540.5) | 5149.4 ms (4954.1–5897.9) | 5439.7 ms (5200.1–6098.1) | 0 | 0 | 542.3 ms (25.8–829.5) |
| 1 | basyx | 5 | 2500 | -586.3 ms (-881.9–-19.3) | -56.1 ms (-98.0–-8.0) | -11.1 ms (-16.4–0.0) | 2487 | 0 | 542.3 ms (25.8–829.5) |
| 10 | adapter | 5 | 2500 | 2954.1 ms (2795.5–3474.8) | 5335.5 ms (5192.2–6286.2) | 5545.8 ms (5415.6–6493.9) | 0 | 0 | 2323.5 ms (1895.7–2468.7) |
| 10 | basyx | 5 | 785 | -2468.9 ms (-2541.8–-2058.1) | -313.5 ms (-526.1–-276.0) | -54.5 ms (-130.5–-15.1) | 783 | 1715 | 2323.5 ms (1895.7–2468.7) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.0% (1.0–1.0%) |
| reconstruct | 2500 | 19.1 ms (18.6–19.8) | 93.2% (91.8–93.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.6 ms (0.6–0.8) | 3.5% (3.4–4.3%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.2% (2.2–2.8%) |
| **pipeline** | 2500 | 20.9 ms (20.0–21.2) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 20.9 ms of end-to-end p50 2963.3 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2942.4 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.0% (0.9–1.1%) |
| reconstruct | 2500 | 18.9 ms (18.6–19.2) | 92.7% (91.7–93.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.7 ms (0.6–0.8) | 3.9% (3.6–4.6%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.3% (2.2–2.8%) |
| **pipeline** | 2500 | 20.4 ms (20.1–20.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 20.4 ms of end-to-end p50 2954.1 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2933.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 6.9 ms (6.5–8.0) | 10.5 ms (8.4–14.1) | 12.2 ms (10.3–16.1) | 0 | 0 | 4.1 ms (4.0–4.2) |
| 1 | basyx | 5 | 2500 | 0.5 ms (0.5–1.3) | 2.5 ms (2.0–3.2) | 4.0 ms (3.7–4.6) | 29 | 0 | 4.1 ms (4.0–4.2) |
| 10 | adapter | 5 | 2500 | 767.5 ms (721.0–836.0) | 1440.4 ms (1373.7–1467.9) | 1499.7 ms (1426.6–1528.9) | 0 | 0 | 379.2 ms (267.2–411.9) |
| 10 | basyx | 5 | 710 | -379.8 ms (-421.3–-259.4) | -52.5 ms (-82.9–-42.3) | -13.7 ms (-33.0–-7.3) | 707 | 1790 | 379.2 ms (267.2–411.9) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 2.2% (1.9–2.3%) |
| reconstruct | 2500 | 5.2 ms (5.1–5.3) | 83.6% (80.9–83.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 8.0% (7.7–10.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.4% (6.0–6.9%) |
| **pipeline** | 2500 | 6.2 ms (6.1–6.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.2 ms of end-to-end p50 6.9 ms — the decomposition accounts for about 89% of the measured latency; the remaining 0.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.9% (0.8–1.0%) |
| reconstruct | 2500 | 4.5 ms (4.4–4.7) | 85.3% (81.2–85.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.2%) |
| publish | 2500 | 0.4 ms (0.3–0.5) | 7.7% (7.5–10.1%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 6.1% (5.9–7.6%) |
| **pipeline** | 2500 | 5.3 ms (5.1–5.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.3 ms of end-to-end p50 767.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 762.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.4 ms (1.3–1.6) | 3.1 ms (2.8–3.6) | 5.4 ms (4.3–6.0) | 5 | 0 | 3.7 ms (3.6–3.9) |
| 1 | basyx | 5 | 2500 | 0.6 ms (0.5–1.4) | 2.1 ms (1.5–2.9) | 4.2 ms (3.1–5.1) | 10 | 0 | 3.7 ms (3.6–3.9) |
| 10 | adapter | 5 | 2500 | 89.6 ms (23.6–119.8) | 127.9 ms (36.2–178.0) | 129.1 ms (38.9–179.8) | 0 | 0 | 9.0 ms (8.6–9.4) |
| 10 | basyx | 5 | 673 | -6.2 ms (-6.5–-4.8) | -2.8 ms (-3.1–5.0) | 1.1 ms (-1.6–43.2) | 648 | 1827 | 9.0 ms (8.6–9.4) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.9% (1.8–1.9%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 58.0% (52.8–59.3%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.1%) |
| publish | 2500 | 0.4 ms (0.3–0.5) | 23.0% (21.9–25.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 17.1% (16.6–19.5%) |
| **pipeline** | 2500 | 1.6 ms (1.6–1.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.6 ms of end-to-end p50 1.4 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.3% (1.2–1.4%) |
| reconstruct | 2500 | 0.9 ms (0.9–1.2) | 56.2% (49.5–58.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 2.6% (1.8–5.0%) |
| publish | 2500 | 0.4 ms (0.3–0.6) | 21.4% (20.8–23.5%) |
| store | 2500 | 0.3 ms (0.3–0.5) | 18.6% (18.1–20.6%) |
| **pipeline** | 2500 | 1.9 ms (1.7–2.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.9 ms of end-to-end p50 89.6 ms — the decomposition accounts for about 2% of the measured latency; the remaining 87.7 ms is the wait before the adapter holds the log record (upstream of every span).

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

## mongo-kafka-c2b-nested-200k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1125.4 ms (913.0–1253.5) | 1986.9 ms (1499.1–2115.1) | 2056.3 ms (1504.9–2151.8) | 0 | 0 | 5.7 ms (5.7–6.0) |
| 1 | basyx | 5 | 2500 | 1.7 ms (1.6–2.4) | 3.9 ms (3.3–4.0) | 6.4 ms (4.8–8.2) | 37 | 0 | 5.7 ms (5.7–6.0) |
| 10 | adapter | 5 | 2500 | 3134.5 ms (3011.9–3215.1) | 5763.6 ms (5654.9–5972.2) | 6038.6 ms (5885.7–6224.8) | 0 | 0 | 1682.1 ms (1426.3–1755.8) |
| 10 | basyx | 5 | 1018 | -1774.6 ms (-1820.7–-1538.7) | -307.0 ms (-354.4–-121.7) | -81.3 ms (-118.0–-2.9) | 1016 | 1482 | 1682.1 ms (1426.3–1755.8) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.9–1.0%) |
| reconstruct | 2500 | 18.8 ms (18.6–18.9) | 85.0% (84.1–85.1%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 2.2 ms (2.2–2.5) | 12.0% (11.9–12.4%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.0% (2.0–2.6%) |
| **pipeline** | 2500 | 21.9 ms (21.6–22.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 21.9 ms of end-to-end p50 1125.4 ms — the decomposition accounts for about 2% of the measured latency; the remaining 1103.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 0.9% (0.8–0.9%) |
| reconstruct | 2500 | 17.7 ms (17.5–18.3) | 85.3% (84.6–85.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 2.2 ms (2.1–2.4) | 11.8% (11.6–12.2%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 2.2% (2.1–2.4%) |
| **pipeline** | 2500 | 20.8 ms (20.6–21.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 20.8 ms of end-to-end p50 3134.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 3113.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-50k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 6.8 ms (6.7–6.9) | 9.2 ms (8.5–9.8) | 11.7 ms (9.6–12.8) | 0 | 0 | 4.3 ms (4.2–4.6) |
| 1 | basyx | 5 | 2500 | 1.1 ms (1.0–1.6) | 3.0 ms (2.1–3.7) | 4.9 ms (4.4–7.1) | 19 | 0 | 4.3 ms (4.2–4.6) |
| 10 | adapter | 5 | 2500 | 735.5 ms (630.5–781.9) | 1376.0 ms (884.5–1435.8) | 1435.0 ms (929.7–1487.5) | 0 | 0 | 327.7 ms (27.7–373.1) |
| 10 | basyx | 5 | 785 | -329.5 ms (-372.4–-22.9) | -32.9 ms (-51.8–31.8) | -11.0 ms (-19.5–55.1) | 763 | 1715 | 327.7 ms (27.7–373.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.1 ms (0.1–0.1) | 1.7% (1.6–1.8%) |
| reconstruct | 2500 | 5.1 ms (5.0–5.1) | 78.2% (75.3–78.6%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.9 ms (0.9–1.1) | 14.8% (14.4–16.6%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.3% (5.1–6.5%) |
| **pipeline** | 2500 | 6.5 ms (6.5–6.7) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 6.5 ms of end-to-end p50 6.8 ms — the decomposition accounts for about 97% of the measured latency; the remaining 0.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.8% (0.8–1.0%) |
| reconstruct | 2500 | 4.6 ms (4.4–4.9) | 78.5% (74.8–79.4%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.8 ms (0.7–1.0) | 14.9% (14.1–16.9%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.6% (5.5–7.4%) |
| **pipeline** | 2500 | 5.8 ms (5.5–6.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.8 ms of end-to-end p50 735.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 729.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## mongo-kafka-c2b-nested-8.8k (mongodb, kafka)

5 repeat(s); median with min–max range across them.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 1.6 ms (1.6–1.7) | 3.4 ms (2.7–5.2) | 6.3 ms (5.4–7.6) | 4 | 0 | 3.7 ms (3.6–3.7) |
| 1 | basyx | 5 | 2500 | 0.9 ms (0.6–1.4) | 2.4 ms (1.9–4.2) | 5.1 ms (4.5–7.2) | 10 | 0 | 3.7 ms (3.6–3.7) |
| 10 | adapter | 5 | 2500 | 109.5 ms (21.2–128.0) | 156.3 ms (31.0–191.0) | 162.7 ms (33.3–193.9) | 0 | 0 | 8.5 ms (8.2–9.1) |
| 10 | basyx | 5 | 681 | -5.9 ms (-6.1–-5.2) | -2.6 ms (-2.9–36.8) | -0.5 ms (-1.0–51.8) | 661 | 1819 | 8.5 ms (8.2–9.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.8% (1.7–1.9%) |
| reconstruct | 2500 | 0.9 ms (0.9–0.9) | 54.2% (49.0–54.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.1% (0.1–0.2%) |
| publish | 2500 | 0.5 ms (0.4–0.6) | 27.4% (26.9–30.2%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 16.3% (15.8–18.8%) |
| **pipeline** | 2500 | 1.7 ms (1.7–2.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 1.7 ms of end-to-end p50 1.6 ms — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 1.2% (1.2–1.3%) |
| reconstruct | 2500 | 1.0 ms (0.9–1.3) | 50.5% (45.9–52.0%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 5.2% (4.2–6.7%) |
| publish | 2500 | 0.5 ms (0.5–0.8) | 25.5% (25.1–27.0%) |
| store | 2500 | 0.3 ms (0.3–0.6) | 17.5% (17.5–19.1%) |
| **pipeline** | 2500 | 2.1 ms (2.0–3.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 2.1 ms of end-to-end p50 109.5 ms — the decomposition accounts for about 2% of the measured latency; the remaining 107.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 298.8 ms (213.3–647.0) | 449.2 ms (375.3–818.7) | 454.1 ms (378.7–825.2) | 0 | 0 | 1.9 ms (1.7–2.2) |
| 10 | adapter | 5 | 2500 | 740.7 ms (716.3–767.2) | 990.8 ms (974.2–1020.6) | 1011.2 ms (996.6–1044.3) | 0 | 0 | 2.1 ms (1.9–2.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 11.7% (10.6–11.9%) |
| handoff | 2500 | 4.3 ms (4.2–4.5) | 76.0% (75.0–76.9%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 6.9% (6.4–7.8%) |
| store | 2500 | 0.3 ms (0.2–0.4) | 5.4% (4.8–6.5%) |
| **pipeline** | 2500 | 5.5 ms (5.4–5.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.5 ms of end-to-end p50 298.8 ms — the decomposition accounts for about 2% of the measured latency; the remaining 293.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 11.5% (11.2–11.9%) |
| handoff | 2500 | 4.3 ms (4.2–4.7) | 76.7% (73.6–77.1%) |
| publish | 2500 | 0.4 ms (0.3–0.4) | 6.9% (6.6–8.3%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 5.2% (4.9–6.6%) |
| **pipeline** | 2500 | 5.9 ms (5.5–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.9 ms of end-to-end p50 740.7 ms — the decomposition accounts for about 1% of the measured latency; the remaining 734.8 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-200k (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 245.9 ms (215.0–419.6) | 395.3 ms (358.2–617.5) | 398.5 ms (364.8–627.4) | 0 | 0 | 1.7 ms (1.4–1.9) |
| 10 | adapter | 5 | 2500 | 735.4 ms (714.5–746.9) | 984.9 ms (961.1–1030.0) | 1004.5 ms (971.8–1055.5) | 0 | 0 | 1.9 ms (1.8–2.0) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 12.0% (10.6–12.4%) |
| handoff | 2500 | 4.4 ms (4.3–4.5) | 75.7% (74.4–76.3%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 6.6% (6.5–8.3%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.4% (5.2–6.8%) |
| **pipeline** | 2500 | 5.6 ms (5.6–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.6 ms of end-to-end p50 245.9 ms — the decomposition accounts for about 2% of the measured latency; the remaining 240.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 11.6% (10.5–12.1%) |
| handoff | 2500 | 4.5 ms (4.2–4.5) | 76.3% (74.8–76.9%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 6.6% (6.4–8.3%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 5.1% (5.0–6.4%) |
| **pipeline** | 2500 | 5.8 ms (5.6–6.1) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.8 ms of end-to-end p50 735.4 ms — the decomposition accounts for about 1% of the measured latency; the remaining 729.6 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-50k (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 254.2 ms (225.9–432.3) | 390.6 ms (377.2–709.9) | 394.5 ms (382.7–725.9) | 0 | 0 | 2.0 ms (1.0–2.0) |
| 10 | adapter | 5 | 2500 | 742.5 ms (708.3–784.0) | 992.9 ms (929.4–1045.8) | 1011.6 ms (953.6–1065.9) | 0 | 0 | 1.9 ms (1.9–2.3) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 12.0% (10.4–12.2%) |
| handoff | 2500 | 4.3 ms (4.2–4.4) | 76.2% (74.2–76.9%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 6.6% (6.4–8.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 5.2% (5.0–6.7%) |
| **pipeline** | 2500 | 5.5 ms (5.4–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.5 ms of end-to-end p50 254.2 ms — the decomposition accounts for about 2% of the measured latency; the remaining 248.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 11.6% (11.0–12.2%) |
| handoff | 2500 | 4.4 ms (4.2–4.5) | 76.3% (74.5–76.9%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 6.7% (6.4–8.2%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 5.1% (5.0–6.3%) |
| **pipeline** | 2500 | 5.8 ms (5.5–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.8 ms of end-to-end p50 742.5 ms — the decomposition accounts for about 1% of the measured latency; the remaining 736.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-8.8k (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 261.7 ms (192.6–424.1) | 405.2 ms (348.6–629.8) | 412.9 ms (351.5–639.2) | 0 | 0 | 1.7 ms (1.6–2.0) |
| 10 | adapter | 5 | 2500 | 736.6 ms (709.4–751.9) | 976.8 ms (966.5–1162.4) | 996.4 ms (988.4–1184.3) | 0 | 0 | 1.9 ms (1.9–2.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 11.8% (10.9–12.3%) |
| handoff | 2500 | 4.3 ms (4.2–4.3) | 75.9% (73.6–76.9%) |
| publish | 2500 | 0.3 ms (0.3–0.5) | 6.7% (6.3–8.5%) |
| store | 2500 | 0.3 ms (0.2–0.4) | 5.3% (4.9–7.0%) |
| **pipeline** | 2500 | 5.5 ms (5.4–5.8) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.5 ms of end-to-end p50 261.7 ms — the decomposition accounts for about 2% of the measured latency; the remaining 256.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 0.6 ms (0.6–0.6) | 11.3% (11.1–11.7%) |
| handoff | 2500 | 4.4 ms (4.3–4.7) | 77.0% (73.1–77.5%) |
| publish | 2500 | 0.3 ms (0.3–0.4) | 6.5% (6.3–8.5%) |
| store | 2500 | 0.3 ms (0.3–0.3) | 5.1% (4.8–6.8%) |
| **pipeline** | 2500 | 5.8 ms (5.6–6.0) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 5.8 ms of end-to-end p50 736.6 ms — the decomposition accounts for about 1% of the measured latency; the remaining 730.7 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-200k (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 72877.0 ms (72587.5–74027.7) | 138160.5 ms (137400.3–140265.9) | 143791.2 ms (143109.7–146046.8) | 0 | 0 | 1.1 ms (1.1–1.5) |
| 10 | adapter | 5 | 2500 | 72556.7 ms (71103.9–75477.3) | 139054.0 ms (137028.1–140654.6) | 145012.8 ms (142877.6–146374.8) | 0 | 0 | 0.6 ms (0.5–0.6) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 290.3 ms (289.7–292.5) | 97.9% (97.8–97.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 5.7 ms (5.7–5.9) | 2.0% (1.9–2.0%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 0.1% (0.1–0.2%) |
| **pipeline** | 2500 | 296.7 ms (296.1–298.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 296.7 ms of end-to-end p50 72877.0 ms — the decomposition accounts for about 0% of the measured latency; the remaining 72580.3 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 289.6 ms (287.1–292.8) | 97.9% (97.8–97.9%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 5.7 ms (5.6–6.0) | 2.0% (1.9–2.0%) |
| store | 2500 | 0.4 ms (0.4–0.5) | 0.1% (0.1–0.2%) |
| **pipeline** | 2500 | 295.7 ms (293.2–299.5) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 295.7 ms of end-to-end p50 72556.7 ms — the decomposition accounts for about 0% of the measured latency; the remaining 72261.0 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-50k (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 18108.7 ms (17622.1–18369.6) | 33887.8 ms (32797.1–34914.5) | 35283.1 ms (34186.4–36419.3) | 0 | 0 | 1.1 ms (0.6–1.6) |
| 10 | adapter | 5 | 2500 | 18310.1 ms (17846.4–19046.4) | 34233.0 ms (33928.4–35304.0) | 35689.0 ms (35378.7–36678.1) | 0 | 0 | 0.6 ms (0.6–0.6) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 70.6 ms (69.2–74.8) | 97.1% (96.8–97.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 1.8 ms (1.7–2.0) | 2.4% (2.3–2.6%) |
| store | 2500 | 0.4 ms (0.3–0.4) | 0.5% (0.5–0.6%) |
| **pipeline** | 2500 | 72.8 ms (71.3–77.6) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 72.8 ms of end-to-end p50 18108.7 ms — the decomposition accounts for about 0% of the measured latency; the remaining 18035.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 70.6 ms (70.5–73.7) | 97.1% (96.8–97.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 1.8 ms (1.8–1.9) | 2.4% (2.3–2.5%) |
| store | 2500 | 0.4 ms (0.4–0.4) | 0.5% (0.5–0.6%) |
| **pipeline** | 2500 | 72.9 ms (72.9–75.9) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 72.9 ms of end-to-end p50 18310.1 ms — the decomposition accounts for about 0% of the measured latency; the remaining 18237.2 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## postgres-kafka-nested-8.8k (postgresql, kafka)

5 repeat(s); median with min–max range across them.

One arm only: BaSyx Go ships no in-request publisher to compare against. The adapter is measured against the ground truth alone.

| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | adapter | 5 | 2500 | 2754.2 ms (2702.0–2800.3) | 4889.4 ms (4842.6–5046.4) | 5075.4 ms (5038.1–5229.5) | 0 | 0 | 1.3 ms (0.5–1.4) |
| 10 | adapter | 5 | 2500 | 3059.5 ms (3009.2–3293.4) | 5654.7 ms (5481.9–5753.9) | 5896.7 ms (5696.3–6021.1) | 0 | 0 | 0.6 ms (0.6–1.1) |

Adapter pipeline decomposition for N=1 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 13.4 ms (12.8–13.5) | 94.1% (92.5–94.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| publish | 2500 | 0.5 ms (0.5–0.6) | 3.7% (3.7–4.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 2.2% (2.1–2.9%) |
| **pipeline** | 2500 | 14.3 ms (13.6–14.4) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 14.3 ms of end-to-end p50 2754.2 ms — the decomposition accounts for about 1% of the measured latency; the remaining 2739.9 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

Adapter pipeline decomposition for N=10 (5 repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.

| Phase | Commits | p50 | Share of pipeline time |
|---|---:|---:|---:|
| receive | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.0%) |
| reconstruct | 2500 | 13.1 ms (12.7–13.2) | 93.9% (92.5–94.2%) |
| handoff | 2500 | 0.0 ms (0.0–0.0) | 0.0% (0.0–0.1%) |
| publish | 2500 | 0.5 ms (0.5–0.6) | 3.8% (3.6–4.7%) |
| store | 2500 | 0.3 ms (0.3–0.4) | 2.2% (2.1–2.7%) |
| **pipeline** | 2500 | 14.0 ms (13.5–14.3) | 100% |

`handoff` is the source waiting for the pipeline to take the item, not work being done — its share is queue depth. The five phases are sequential *for one commit*, which is why they divide that commit's pipeline time between them; across commits they overlap, because a commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: a little in-memory work sits between the span boundaries and is counted in none of them, so the phases sum to slightly less than the pipeline span they are shares of.

Pipeline p50 14.0 ms of end-to-end p50 3059.5 ms — the decomposition accounts for about 0% of the measured latency; the remaining 3045.5 ms is the wait before the adapter holds the log record (upstream of every span).

Matched commits 2500; unmatched 0; orphan spans 0; duplicate commit keys 0.

## Submodel-size axis

The commit-to-broker p50 of the adapter arm at the measured dataset sizes, one snapshot and stack rebuild per size. Only the adapter arm is shown: at N=10 the in-request arm's distribution is over survivors (see above) and its figure is not interpretable. `vs. smallest` is the row's p50 over the smallest size of its group — the Stage-1 ~8.8 kB baseline when it is present, whose ratio is 1.0 by definition. Groups are kept apart by transport as well as backend and placement: a Kafka figure and an MQTT figure are not the same quantity, so mixing them into one ratio base would be the same defect the main table warns about.

The two placements are the ticket's trap table. A **top-level** probe's root is one row, so on PostgreSQL the document size never reaches the publish path; a probe **nested inside the dataset's Payload container** has the whole submodel as its root, so on PostgreSQL the cost scales with the submodel like it already does on MongoDB — where every PATCH rewrites and re-emits the whole document regardless of placement. A flat PostgreSQL/nested column would therefore be an artefact of the probe's position, and measuring only one placement could not tell that apart from a backend property.

| Backend | Transport | Placement | Submodel | N=1 p50 | N=10 p50 | N=1 vs. smallest | N=10 vs. smallest |
|---|---|---|---:|---:|---:|---:|---:|
| mongodb | kafka | nested | 8800 B | 1.6 ms (1.6–1.7) | 109.5 ms (21.2–128.0) | 1.00× | 1.00× |
| mongodb | kafka | nested | 50000 B | 6.8 ms (6.7–6.9) | 735.5 ms (630.5–781.9) | 4.20× | 6.72× |
| mongodb | kafka | nested | 200000 B | 1125.4 ms (913.0–1253.5) | 3134.5 ms (3011.9–3215.1) | 699.37× | 28.63× |
| mongodb | kafka | top-level | 8800 B | 1.4 ms (1.3–1.6) | 89.6 ms (23.6–119.8) | 1.00× | 1.00× |
| mongodb | kafka | top-level | 50000 B | 6.9 ms (6.5–8.0) | 767.5 ms (721.0–836.0) | 4.97× | 8.56× |
| mongodb | kafka | top-level | 200000 B | 3205.1 ms (3050.2–3314.6) | 3077.1 ms (3056.8–3172.8) | 2295.62× | 34.33× |
| mongodb | kafka | top-level | 200000 B | 2963.3 ms (2926.1–3540.5) | 2954.1 ms (2795.5–3474.8) | 2122.39× | 32.96× |
| postgresql | kafka | nested | 8800 B | 2754.2 ms (2702.0–2800.3) | 3059.5 ms (3009.2–3293.4) | 1.00× | 1.00× |
| postgresql | kafka | nested | 50000 B | 18108.7 ms (17622.1–18369.6) | 18310.1 ms (17846.4–19046.4) | 6.57× | 5.98× |
| postgresql | kafka | nested | 200000 B | 72877.0 ms (72587.5–74027.7) | 72556.7 ms (71103.9–75477.3) | 26.46× | 23.72× |
| postgresql | kafka | top-level | 8800 B | 261.7 ms (192.6–424.1) | 736.6 ms (709.4–751.9) | 1.00× | 1.00× |
| postgresql | kafka | top-level | 50000 B | 254.2 ms (225.9–432.3) | 742.5 ms (708.3–784.0) | 0.97× | 1.01× |
| postgresql | kafka | top-level | 200000 B | 245.9 ms (215.0–419.6) | 735.4 ms (714.5–746.9) | 0.94× | 1.00× |

## Notes

500 ops per cell, 100-op sanity gate, 15 s settle, concurrency 1 and 10, REPEATS=5 via evaluation/compose/run-ordering.sh, each arm run on its own with no other stack on the host. The probe is a single element of a single submodel, so every event passes through one serial pipeline — the N=10 figures are a single-shard drain, not a per-event cost.

The PostgreSQL figures are set by a deliberately provoked condition and are not a general performance statement. The source keeps an on-disk identity index whose write is made durable once per source transaction, on the pipeline's own goroutine; the sweep drives commits past the rate that fsync sustains, so the latency reported here is queue depth against that ceiling. In this run the index lives on a named volume (adapter-identity-postgres:/data), and the numbers are unchanged from the prior run with the index on the container's writable layer (handoff 4.3 ms p50 then and now): on this host the named volume and the overlay filesystem sit on the same virtual disk, so the fsync cost is the disk, not the filesystem layer. A tmpfs control run (index on, fsync effectively free) drops the same arm to ~1.5 ms p50 pipeline — bbolt's own work is the residual, not the storage path. The per-commit pipeline sum, not the latency p50, is the figure that describes the adapter; the latency p50 describes this workload against this storage path.

The mongo-kafka-c2b-bridge run adds cmd/bridge (the BasicEventElement-driven router) as a third, simultaneous arm alongside basyx and adapter, comparing all three against one shared load on the same 40k-shell/240k-submodel dataset. The harness registers a single BasicEventElement on the probe submodel's element and only that element is routed. All 5 repeats were clean on both the adapter and bridge arms: zero lost/stale/unexpected/skipped events, zero misaddressed, zero inversions. At N=1 the bridge's per-repeat p50 (1.9-2.4 ms, median 2.0 ms) runs consistently a few tenths of a millisecond above the adapter's (1.6-2.0 ms, median 1.6 ms) across all 5 repeats — a small, repeatable cost attributable to the routing-index lookup the adapter's own path does not do. At N=10 the two arms' per-repeat p50s interleave with no consistent direction (bridge higher in 3 of 5 repeats, lower in 2 of 5; medians 59.8 ms vs 46.5 ms, but both ranges span roughly 36-205 ms across repeats), so the N=10 difference is within run-to-run noise rather than a measured effect. The bridge's own span decomposition was unavailable (span stream not readable from EVENT_METRICS/container log) so only the adapter's pipeline decomposition is shown for this arm. Before the measured repeats began, the bridge performed one unmeasured, one-time full-repository BasicEventElement scan of the 40k-shell/240k-submodel dataset (0 pre-existing registrations found) that took 82.8 s (2026-09-06T08:59:58.03Z start to 09:01:20.85Z 'route: index built from scan') — this is a fixed startup cost of the router's live index, not part of any measured latency figure, and would recur on every bridge restart against a repository this size.
