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
| small-property | json | 650 | — | 15 |
| small-property | json+string | 684 | +5.2% | 15 |
| small-property | json+base64 | 722 | +11.1% | 15 |
| small-property | json+blob | 765 | +17.7% | 15 |
| medium-submodel | json | 3285 | — | 15 |
| medium-submodel | json+string | 3705 | +12.8% | 15 |
| medium-submodel | json+base64 | 4242 | +29.1% | 15 |
| medium-submodel | json+blob | 4285 | +30.4% | 15 |
| large-submodel | json | 21768 | — | 15 |
| large-submodel | json+string | 24888 | +14.3% | 15 |
| large-submodel | json+base64 | 28886 | +32.7% | 15 |
| large-submodel | json+blob | 28929 | +32.9% | 15 |

## Encode / decode cost

In-process micro-benchmark, no broker involved. Absolute figures scatter between runs — read the ratio table below for the comparison.

| Fixture | Mode | Stage | k | ns/op | MB/s | allocs/op |
|---|---|---|---:|---:|---:|---:|
| small-property | json | encode | 5 | 3558 [3490–3639] | 174.2 [170.3–177.6] | 49 [49–49] |
| small-property | json | decode | 5 | 6087 [6032–6249] | 101.8 [99.2–102.8] | 89 [89–89] |
| small-property | json+string | encode | 5 | 4072 [3968–4237] | 160.2 [154.0–164.4] | 52 [52–52] |
| small-property | json+string | decode | 5 | 7962 [7937–8253] | 81.9 [79.0–82.2] | 103 [103–103] |
| small-property | json+base64 | encode | 5 | 4199 [4156–4351] | 164.0 [158.3–165.7] | 53 [53–53] |
| small-property | json+base64 | decode | 5 | 8092 [8036–8394] | 85.1 [82.0–85.7] | 103 [103–103] |
| small-property | json+blob | encode | 5 | 4302 [4229–4586] | 169.6 [159.1–172.5] | 53 [53–53] |
| small-property | json+blob | decode | 5 | 8502 [8405–8980] | 85.8 [81.2–86.8] | 104 [104–104] |
| medium-submodel | json | encode | 5 | 21228 [20856–22253] | 147.6 [140.8–150.2] | 312 [312–312] |
| medium-submodel | json | decode | 5 | 29005 [28586–30305] | 108.0 [103.4–109.6] | 476 [476–476] |
| medium-submodel | json+string | encode | 5 | 26983 [26686–28288] | 130.9 [124.9–132.4] | 315 [315–315] |
| medium-submodel | json+string | decode | 5 | 45045 [43488–46806] | 78.4 [75.5–81.2] | 493 [493–493] |
| medium-submodel | json+base64 | encode | 5 | 28311 [28065–28752] | 142.9 [140.7–144.1] | 316 [316–316] |
| medium-submodel | json+base64 | decode | 5 | 45732 [45590–48358] | 88.5 [83.7–88.7] | 493 [493–493] |
| medium-submodel | json+blob | encode | 5 | 28970 [28459–30969] | 141.1 [132.0–143.6] | 316 [316–316] |
| medium-submodel | json+blob | decode | 5 | 46560 [45236–48804] | 87.8 [83.7–90.3] | 494 [494–494] |
| large-submodel | json | encode | 5 | 155096 [151225–159808] | 133.8 [129.9–137.3] | 2202 [2202–2202] |
| large-submodel | json | decode | 5 | 184978 [181647–191899] | 112.2 [108.2–114.3] | 3269 [3269–3269] |
| large-submodel | json+string | encode | 5 | 185160 [183699–192343] | 128.2 [123.4–129.2] | 2205 [2205–2205] |
| large-submodel | json+string | decode | 5 | 291337 [287971–312407] | 81.5 [76.0–82.4] | 3286 [3286–3286] |
| large-submodel | json+base64 | encode | 5 | 197006 [193336–210861] | 139.8 [130.6–142.5] | 2206 [2206–2206] |
| large-submodel | json+base64 | decode | 5 | 300491 [296867–306045] | 91.7 [90.0–92.8] | 3286 [3286–3286] |
| large-submodel | json+blob | encode | 5 | 199604 [192538–206191] | 138.2 [133.8–143.3] | 2206 [2206–2206] |
| large-submodel | json+blob | decode | 5 | 293900 [289612–308226] | 93.9 [89.5–95.3] | 3287 [3287–3287] |

## Encode/decode cost ratio

`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, never as the ratio of two medians. Machine load is common to both modes inside a run, so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens of percent between runs while these ratios do not. A value above 1.0 means `json+blob` costs more.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | encode | 5 | 1.211 [1.182–1.289] |
| small-property | decode | 5 | 1.397 [1.381–1.458] |
| medium-submodel | encode | 5 | 1.365 [1.341–1.421] |
| medium-submodel | decode | 5 | 1.610 [1.561–1.643] |
| large-submodel | encode | 5 | 1.287 [1.258–1.296] |
| large-submodel | decode | 5 | 1.606 [1.566–1.618] |

## Producer-to-broker publish latency

Encode + network write + broker ack, against a single-broker Kafka testcontainer with `acks=all`. Each repeat contributes its own percentiles over the measured publishes; the cells below are the median of those across repeats.

| Fixture | Mode | k | ops/run | p50 (µs) | p95 (µs) | p99 (µs) | mean (µs) |
|---|---|---:|---:|---:|---:|---:|---:|
| small-property | json | 10 | 500 | 528 [514–557] | 1101 [1040–1116] | 1588 [1348–2333] | 564 [523–576] |
| small-property | json+string | 10 | 500 | 534 [515–559] | 1078 [1037–1246] | 1830 [1310–3023] | 576 [520–618] |
| small-property | json+base64 | 10 | 500 | 529 [516–559] | 1087 [1050–1186] | 1871 [1334–2290] | 572 [533–592] |
| small-property | json+blob | 10 | 500 | 524 [517–557] | 1085 [1045–1239] | 1742 [1232–2481] | 557 [539–604] |
| medium-submodel | json | 10 | 500 | 514 [513–518] | 1029 [884–1085] | 1210 [1030–1970] | 490 [461–531] |
| medium-submodel | json+string | 10 | 500 | 515 [513–517] | 1048 [982–1077] | 1325 [1149–2116] | 527 [506–551] |
| medium-submodel | json+base64 | 10 | 500 | 515 [513–524] | 1044 [1018–1120] | 1571 [1101–2463] | 543 [487–567] |
| medium-submodel | json+blob | 10 | 500 | 516 [513–518] | 1035 [1017–1053] | 1396 [1109–2340] | 532 [499–557] |
| large-submodel | json | 10 | 500 | 44242 [44168–44418] | 53775 [51732–54522] | 58284 [57559–58785] | 44500 [44231–44763] |
| large-submodel | json+string | 10 | 500 | 44218 [44085–44476] | 52851 [52023–55077] | 58113 [56534–60129] | 44455 [43778–44972] |
| large-submodel | json+base64 | 10 | 500 | 44284 [44168–44378] | 53342 [51918–55292] | 58516 [57407–59728] | 44521 [44282–44829] |
| large-submodel | json+blob | 10 | 500 | 44270 [44099–44297] | 53410 [52620–54352] | 58762 [56422–59457] | 44442 [44138–44715] |

## Publish-latency ratio

The same per-run construction applied to the publish path. Read the sign before the magnitude: a ratio whose min–max range straddles 1.0, or whose sign flips between runs, is no effect. But a range sitting tight against 1.0 is not automatically agreement either — if the absolute latencies of that fixture are dominated by something common to both arms, the ratio is forced to 1.0 by construction. Check the absolutes in the table above before reading a 1.000 as a null.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | p50 | 10 | 1.005 [0.983–1.033] |
| small-property | p95 | 10 | 1.000 [0.940–1.111] |
| small-property | mean | 10 | 1.021 [0.946–1.065] |
| medium-submodel | p50 | 10 | 1.002 [0.998–1.004] |
| medium-submodel | p95 | 10 | 1.011 [0.966–1.165] |
| medium-submodel | mean | 10 | 1.076 [1.007–1.115] |
| large-submodel | p50 | 10 | 1.000 [0.997–1.002] |
| large-submodel | p95 | 10 | 0.998 [0.973–1.031] |
| large-submodel | mean | 10 | 0.999 [0.994–1.005] |

## Run constants

| Constant | Value |
|---|---|
| Host | go test natively on the Windows host; Docker VM (31 GiB) held only the idle buildkit container before each block |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | 401bae7 (tag eval-2026-12-15; run tree cfa5edd, identical outside evaluation/docs) |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-12-07 (campaign `eval-2026-12-15`, blocks
B1-encoding and B1-publish), covering all four payload encodings (`json`,
`json+string`, `json+base64`, `json+blob`). Wire sizes are exact and identical
across all fifteen runs, and identical to the 2026-11-16 set: the three
fixtures' wire bytes did not change. The #237 change of `subjectId` to an object
does not reach them because no fixture sets it.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.2 / +12.8 / +14.3 %, `json+base64` +11.1 / +29.1 / +32.7 %,
`json+blob` +17.7 / +30.4 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper adds a constant 43 B over `json+base64` on
every fixture.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.15 / 1.28 / 1.21 to encode and 1.32 / 1.53 / 1.59 to
decode, `+base64` 1.20 / 1.33 / 1.27 and 1.34 / 1.60 / 1.60, `+blob` 1.21 / 1.36 /
1.29 and 1.40 / 1.61 / 1.61. The decode ratio exceeds the encode ratio in all 5 runs
of every cell and mode, so decoding is where the wrapped encodings cost most, and
every subscriber pays it while the producer encodes once.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 1.005 / 1.002 / 1.000 (small / medium / large). The small fixture shows no
difference (range 0.983-1.033, straddling 1.0). The medium fixture shows a
consistent but negligible +0.2 % (9 of 10 runs above 1.0, max +0.45 %, about 1 µs
on 515 µs). The large fixture sits at a mode-independent ~44 ms floor of the setup
(44.1-44.5 ms in every mode and run), so its ratio of 1.000 says nothing about the
encoder. The +2.5 % on the medium fixture in the 2026-11-16 set
(range 1.002-1.074) does not recur here.

**Order balance of the publish rows.** The publishes alternate their mode order on
odd iterations, so `json` and `json+blob`, which sit first and last, are
position-balanced, and the quoted ratio is. `json+string` and `json+base64` always
sit in the middle slots, so their publish rows are not order-balanced.

## Validity

The runs used the run tree at `cfa5edd`, identical to tag `eval-2026-12-15`
(adapter commit `401bae7`) outside `evaluation/docs`, via the campaign runner with
`-count=1` (no cached results in the logs). `go test` ran natively on the Windows
host, so the encode/decode micro-benchmark ran outside the Docker VM. Before each
block the Docker VM held only the idle buildkit container (docker stats in the
campaign folder's `head.txt`). Load on the Windows side is not recorded. The
benchmark encodes the wire payload of *pre-built* events, so the adapter's
change-stream reconstruction is never on its path.

