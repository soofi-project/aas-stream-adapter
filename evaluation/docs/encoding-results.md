# Payload-encoding benchmark results

Wire size, encode/decode cost, and producer-to-broker publish latency of the adapter's payload encoding modes (those present in the result set; `json+blob` is the spec-mandated one). Measured with `evaluation/benchmark/`; regenerated, not hand-edited.

## Protocol

- **Runs loaded:** 15 carrying sizes, 5 carrying encode/decode throughput, 10 carrying publish latency.
  Size+throughput and size+latency come from two different entry points (`TestEncodingComparison` and `TestPublishLatency`), so the counts differ by design.
- **Sizes are exact**, not medians. They are deterministic to the byte; the aggregator fails rather than reporting a median if repeats disagree.
- **Every timing cell is the median over its k repeats**, with the min–max range in brackets. A cell resting on a single value prints that value bare: a zero-width range would suggest a dispersion that was never measured. A cell with nothing behind it prints `—` rather than a zero, which would read as a measurement.
  The k column counts the runs that contributed to the row. A statistic whose value was unusable in some run (a degenerate zero or NaN) is reduced from fewer values than k, and its bracket shows the range of those that survived.
- **Ratios are per-run first**, then reduced across runs. See the ratio tables.
- **The two publish-latency modes are measured interleaved**, one publish per mode per iteration, with the order alternating on odd iterations. Measuring the modes one arm after the other puts any drift over the run systematically on the second arm, which at this effect size would be indistinguishable from the effect itself. The interleaving is what makes a single-digit-percent difference here worth reading at all.
- **Publish latency per run and cell:** 50 warm-up publishes discarded, 500 measured.

## Wire size

Exact byte counts of the encoded message value. Deterministic: identical in every repeat.

| Fixture | Mode | Bytes | Overhead vs. json | k |
|---|---|---:|---:|---:|
| small-property | json | 634 | — | 15 |
| small-property | json+string | 668 | +5.4% | 15 |
| small-property | json+base64 | 706 | +11.4% | 15 |
| small-property | json+blob | 749 | +18.1% | 15 |
| medium-submodel | json | 3269 | — | 15 |
| medium-submodel | json+string | 3689 | +12.8% | 15 |
| medium-submodel | json+base64 | 4226 | +29.3% | 15 |
| medium-submodel | json+blob | 4269 | +30.6% | 15 |
| large-submodel | json | 21752 | — | 15 |
| large-submodel | json+string | 24872 | +14.3% | 15 |
| large-submodel | json+base64 | 28870 | +32.7% | 15 |
| large-submodel | json+blob | 28913 | +32.9% | 15 |

## Encode / decode cost

In-process micro-benchmark, no broker involved. Absolute figures scatter between runs — read the ratio table below for the comparison.

| Fixture | Mode | Stage | k | ns/op | MB/s | allocs/op |
|---|---|---|---:|---:|---:|---:|
| small-property | json | encode | 5 | 3476 [3396–3508] | 173.9 [172.4–178.0] | 49 [49–49] |
| small-property | json | decode | 5 | 6003 [5963–6028] | 100.7 [100.3–101.4] | 89 [89–89] |
| small-property | json+string | encode | 5 | 4046 [4012–4088] | 157.5 [155.8–158.8] | 52 [52–52] |
| small-property | json+string | decode | 5 | 7975 [7854–8218] | 79.9 [77.5–81.1] | 103 [103–103] |
| small-property | json+base64 | encode | 5 | 4216 [4138–4344] | 159.7 [155.0–162.7] | 53 [53–53] |
| small-property | json+base64 | decode | 5 | 8184 [8151–8419] | 82.3 [80.0–82.6] | 103 [103–103] |
| small-property | json+blob | encode | 5 | 4305 [4220–4423] | 165.9 [161.5–169.3] | 53 [53–53] |
| small-property | json+blob | decode | 5 | 8629 [8479–8709] | 82.8 [82.0–84.2] | 104 [104–104] |
| medium-submodel | json | encode | 5 | 21321 [20873–21903] | 146.2 [142.3–149.4] | 312 [312–312] |
| medium-submodel | json | decode | 5 | 28523 [28092–28654] | 109.3 [108.8–111.0] | 476 [476–476] |
| medium-submodel | json+string | encode | 5 | 26952 [26479–28275] | 130.5 [124.4–132.9] | 315 [315–315] |
| medium-submodel | json+string | decode | 5 | 45223 [44949–45427] | 77.8 [77.4–78.3] | 493 [493–493] |
| medium-submodel | json+base64 | encode | 5 | 28473 [27785–31474] | 141.5 [128.0–145.1] | 316 [316–316] |
| medium-submodel | json+base64 | decode | 5 | 45844 [44826–48157] | 87.9 [83.7–89.9] | 493 [493–493] |
| medium-submodel | json+blob | encode | 5 | 29516 [28886–29820] | 137.9 [136.5–140.9] | 316 [316–316] |
| medium-submodel | json+blob | decode | 5 | 46158 [44765–46477] | 88.2 [87.6–90.9] | 494 [494–494] |
| large-submodel | json | encode | 5 | 149319 [147254–152886] | 138.9 [135.7–140.9] | 2202 [2202–2202] |
| large-submodel | json | decode | 5 | 187497 [183502–193448] | 110.6 [107.2–113.0] | 3269 [3269–3269] |
| large-submodel | json+string | encode | 5 | 189369 [184237–190336] | 125.3 [124.6–128.7] | 2205 [2205–2205] |
| large-submodel | json+string | decode | 5 | 295494 [289825–298357] | 80.3 [79.5–81.8] | 3286 [3286–3286] |
| large-submodel | json+base64 | encode | 5 | 197523 [195844–206883] | 139.4 [133.1–140.6] | 2206 [2206–2206] |
| large-submodel | json+base64 | decode | 5 | 308923 [301415–322559] | 89.1 [85.4–91.3] | 3286 [3286–3286] |
| large-submodel | json+blob | encode | 5 | 199099 [193275–204731] | 138.5 [134.7–142.7] | 2206 [2206–2206] |
| large-submodel | json+blob | decode | 5 | 299576 [293162–303927] | 92.0 [90.7–94.1] | 3287 [3287–3287] |

## Encode/decode cost ratio

`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, never as the ratio of two medians. Machine load is common to both modes inside a run, so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens of percent between runs while these ratios do not. A value above 1.0 means `json+blob` costs more.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | encode | 5 | 1.240 [1.207–1.302] |
| small-property | decode | 5 | 1.438 [1.422–1.449] |
| medium-submodel | encode | 5 | 1.361 [1.343–1.414] |
| medium-submodel | decode | 5 | 1.622 [1.569–1.632] |
| large-submodel | encode | 5 | 1.331 [1.294–1.363] |
| large-submodel | decode | 5 | 1.584 [1.549–1.656] |

## Producer-to-broker publish latency

Encode + network write + broker ack, against a single-broker Kafka testcontainer with `acks=all`. Each repeat contributes its own percentiles over the measured publishes; the cells below are the median of those across repeats.

| Fixture | Mode | k | ops/run | p50 (µs) | p95 (µs) | p99 (µs) | mean (µs) |
|---|---|---:|---:|---:|---:|---:|---:|
| small-property | json | 10 | 500 | 531 [520–558] | 1072 [1036–1131] | 1322 [1226–1473] | 558 [544–597] |
| small-property | json+string | 10 | 500 | 531 [518–552] | 1050 [1018–1106] | 1278 [1151–1528] | 556 [519–583] |
| small-property | json+base64 | 10 | 500 | 533 [524–554] | 1048 [1028–1084] | 1236 [1173–1469] | 569 [539–592] |
| small-property | json+blob | 10 | 500 | 534 [529–553] | 1055 [1031–1108] | 1295 [1155–1463] | 555 [544–588] |
| medium-submodel | json | 10 | 500 | 517 [512–522] | 1015 [958–1036] | 1151 [1095–1241] | 507 [472–527] |
| medium-submodel | json+string | 10 | 500 | 520 [515–526] | 1050 [1000–1084] | 1195 [1142–1490] | 549 [500–579] |
| medium-submodel | json+base64 | 10 | 500 | 518 [516–526] | 1039 [1018–1088] | 1233 [1161–1573] | 539 [521–575] |
| medium-submodel | json+blob | 10 | 500 | 521 [514–533] | 1047 [1030–1077] | 1368 [1142–1570] | 545 [522–563] |
| large-submodel | json | 10 | 500 | 45626 [45433–45832] | 56649 [54735–58047] | 62031 [60457–62701] | 45834 [45286–46025] |
| large-submodel | json+string | 10 | 500 | 45901 [45177–46154] | 56473 [55028–58166] | 61323 [59124–62526] | 45942 [45301–46096] |
| large-submodel | json+base64 | 10 | 500 | 46001 [45310–46456] | 57002 [55191–58769] | 62507 [59810–62748] | 45862 [45570–46566] |
| large-submodel | json+blob | 10 | 500 | 46012 [45610–46379] | 56608 [55542–56927] | 61819 [59679–62757] | 45980 [45614–46196] |

## Publish-latency ratio

The same per-run construction applied to the publish path. Read the sign before the magnitude: a ratio whose min–max range straddles 1.0, or whose sign flips between runs, is no effect. But a range sitting tight against 1.0 is not automatically agreement either — if the absolute latencies of that fixture are dominated by something common to both arms, the ratio is forced to 1.0 by construction. Check the absolutes in the table above before reading a 1.000 as a null.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | p50 | 10 | 1.004 [0.979–1.030] |
| small-property | p95 | 10 | 0.991 [0.961–1.029] |
| small-property | mean | 10 | 0.998 [0.972–1.048] |
| medium-submodel | p50 | 10 | 1.006 [1.000–1.021] |
| medium-submodel | p95 | 10 | 1.034 [1.000–1.082] |
| medium-submodel | mean | 10 | 1.076 [1.027–1.134] |
| large-submodel | p50 | 10 | 1.008 [1.002–1.013] |
| large-submodel | p95 | 10 | 0.999 [0.957–1.035] |
| large-submodel | mean | 10 | 1.005 [0.994–1.016] |

## Run constants

| Constant | Value |
|---|---|
| Host | go test natively on the Windows host; Docker VM (31 GiB) held only the idle buildkit container before each block |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | 02144bf (tag eval-2026-12-16) |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-12-17 (campaign `eval-2026-12-16`, blocks
B1-encoding-rerun1 and B1-publish), covering all four payload encodings (`json`,
`json+string`, `json+base64`, `json+blob`). Wire sizes are exact and identical
across all fifteen runs. They are 16 B smaller than in campaign `eval-2026-12-15`
on every fixture and mode, because the default `changeType` vocabulary changed to
the IDTA Discussion Paper's IRIs between the two builds. The change of reporting
granularity does not reach them: the benchmark encodes pre-built events.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.4 / +12.8 / +14.3 %, `json+base64` +11.4 / +29.3 / +32.7 %,
`json+blob` +18.1 / +30.6 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper adds a constant 43 B over `json+base64` on
every fixture.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.17 / 1.25 / 1.25 to encode and 1.33 / 1.59 / 1.58 to
decode, `+base64` 1.21 / 1.35 / 1.33 and 1.37 / 1.61 / 1.67, `+blob` 1.24 / 1.36 /
1.33 and 1.44 / 1.62 / 1.58. The decode ratio exceeds the encode ratio in all 5 runs
of every cell and mode, so decoding is where the wrapped encodings cost most, and
every subscriber pays it while the producer encodes once.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 1.004 / 1.006 / 1.008 (small / medium / large). The small fixture shows no
difference (range 0.979-1.030, straddling 1.0, 6 of 10 runs above it). The medium
fixture shows a consistent but small +0.6 % (range 1.000-1.021, about 3 µs on
517 µs). The large fixture sits at a ~46 ms floor of the setup (45.2-46.5 ms in
every mode and run), and `json+blob` is above `json` there in all 10 runs by
+0.2 to +1.3 % (73-599 µs, median 0.36 ms on the floor).

**Order balance of the publish rows.** The publishes alternate their mode order on
odd iterations, so `json` and `json+blob`, which sit first and last, are
position-balanced, and the quoted ratio is. `json+string` and `json+base64` always
sit in the middle slots, so their publish rows are not order-balanced.

**The first encode/decode block is not curated.** Block B1-encoding of the
campaign (2026-12-17, 04:04-04:07) gave ratios far above the previous campaign's
on the small fixture (decode up to 2.04x as a median) and single outlier runs on
the others, and in one run the encode ratio exceeded the decode ratio. An interleaved A/B of the previous and the evaluated build on the same host
(three runs each) gave equal ratios for both, with decoding the costlier stage in
every run, so the deviation is not an effect of the code. The block was rerun
once, whole, as B1-encoding-rerun1, and only the rerun is curated. Its sizes
equal those of the first block to the byte.

## Validity

The runs used the run tree at tag `eval-2026-12-16` (adapter commit `02144bf`),
via the campaign runner with `-count=1` (no cached results in the logs). `go test`
ran natively on the Windows host, so the encode/decode micro-benchmark ran outside
the Docker VM. Before each block the Docker VM held only the idle buildkit
container (docker stats in the campaign folder's `head.txt`). Load on the Windows
side is not recorded. The benchmark encodes the wire payload of *pre-built*
events, so the adapter's change-stream reconstruction is never on its path.

