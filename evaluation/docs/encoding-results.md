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
| small-property | json | encode | 5 | 4315 [4281–4321] | 140.1 [139.9–141.2] | 49 [49–49] |
| small-property | json | decode | 5 | 7146 [7111–7156] | 84.6 [84.5–85.0] | 89 [89–89] |
| small-property | json+string | encode | 5 | 4953 [4808–4996] | 128.6 [127.5–132.5] | 52 [52–52] |
| small-property | json+string | decode | 5 | 9431 [9275–9461] | 67.5 [67.3–68.7] | 103 [103–103] |
| small-property | json+base64 | encode | 5 | 5170 [5131–5239] | 130.2 [128.5–131.2] | 53 [53–53] |
| small-property | json+base64 | decode | 5 | 9726 [9580–9835] | 69.2 [68.5–70.3] | 103 [103–103] |
| small-property | json+blob | encode | 5 | 5286 [5260–5314] | 135.1 [134.4–135.8] | 53 [53–53] |
| small-property | json+blob | decode | 5 | 10080 [9768–10195] | 70.9 [70.1–73.1] | 104 [104–104] |
| medium-submodel | json | encode | 5 | 25765 [25331–25924] | 121.0 [120.3–123.1] | 312 [312–312] |
| medium-submodel | json | decode | 5 | 34658 [33684–35059] | 90.0 [88.9–92.6] | 476 [476–476] |
| medium-submodel | json+string | encode | 5 | 32765 [32018–33166] | 107.4 [106.1–109.9] | 315 [315–315] |
| medium-submodel | json+string | decode | 5 | 53441 [50736–53720] | 65.8 [65.5–69.3] | 493 [493–493] |
| medium-submodel | json+base64 | encode | 5 | 35823 [33792–35968] | 112.5 [112.1–119.3] | 316 [316–316] |
| medium-submodel | json+base64 | decode | 5 | 57167 [56591–57863] | 70.5 [69.7–71.2] | 493 [493–493] |
| medium-submodel | json+blob | encode | 5 | 35699 [35480–35975] | 114.0 [113.2–114.7] | 316 [316–316] |
| medium-submodel | json+blob | decode | 5 | 55799 [55520–56386] | 73.0 [72.2–73.3] | 494 [494–494] |
| large-submodel | json | encode | 5 | 177800 [174681–179647] | 116.7 [115.5–118.8] | 2202 [2202–2202] |
| large-submodel | json | decode | 5 | 229098 [223503–229444] | 90.5 [90.4–92.8] | 3269 [3269–3269] |
| large-submodel | json+string | encode | 5 | 223091 [219669–223213] | 106.3 [106.3–108.0] | 2205 [2205–2205] |
| large-submodel | json+string | decode | 5 | 357633 [340031–359596] | 66.3 [66.0–69.8] | 3286 [3286–3286] |
| large-submodel | json+base64 | encode | 5 | 241988 [236186–243569] | 113.8 [113.0–116.6] | 2206 [2206–2206] |
| large-submodel | json+base64 | decode | 5 | 382502 [379932–384090] | 72.0 [71.7–72.5] | 3286 [3286–3286] |
| large-submodel | json+blob | encode | 5 | 242626 [237995–244693] | 113.6 [112.7–115.9] | 2206 [2206–2206] |
| large-submodel | json+blob | decode | 5 | 377386 [368719–380511] | 73.1 [72.5–74.8] | 3287 [3287–3287] |

## Encode/decode cost ratio

`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, never as the ratio of two medians. Machine load is common to both modes inside a run, so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens of percent between runs while these ratios do not. A value above 1.0 means `json+blob` costs more.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | encode | 5 | 1.223 [1.219–1.241] |
| small-property | decode | 5 | 1.414 [1.365–1.434] |
| medium-submodel | encode | 5 | 1.388 [1.382–1.401] |
| medium-submodel | decode | 5 | 1.616 [1.608–1.648] |
| large-submodel | encode | 5 | 1.367 [1.351–1.368] |
| large-submodel | decode | 5 | 1.656 [1.645–1.661] |

## Producer-to-broker publish latency

Encode + network write + broker ack, against a single-broker Kafka testcontainer with `acks=all`. Each repeat contributes its own percentiles over the measured publishes; the cells below are the median of those across repeats.

| Fixture | Mode | k | ops/run | p50 (µs) | p95 (µs) | p99 (µs) | mean (µs) |
|---|---|---:|---:|---:|---:|---:|---:|
| small-property | json | 10 | 500 | 244 [221–270] | 486 [402–571] | 861 [663–995] | 281 [257–315] |
| small-property | json+string | 10 | 500 | 246 [227–260] | 454 [393–506] | 676 [540–797] | 279 [256–295] |
| small-property | json+base64 | 10 | 500 | 242 [225–258] | 454 [388–482] | 705 [587–960] | 282 [257–299] |
| small-property | json+blob | 10 | 500 | 250 [225–260] | 469 [385–555] | 683 [644–844] | 284 [250–309] |
| medium-submodel | json | 10 | 500 | 266 [252–284] | 344 [312–391] | 851 [407–962] | 282 [259–301] |
| medium-submodel | json+string | 10 | 500 | 281 [267–313] | 365 [333–394] | 745 [606–1048] | 298 [282–327] |
| medium-submodel | json+base64 | 10 | 500 | 286 [266–301] | 371 [353–415] | 885 [691–1029] | 303 [290–333] |
| medium-submodel | json+blob | 10 | 500 | 281 [267–319] | 367 [336–412] | 946 [659–1055] | 298 [287–335] |
| large-submodel | json | 10 | 500 | 464 [426–509] | 771 [615–1063] | 1300 [1223–1385] | 504 [479–547] |
| large-submodel | json+string | 10 | 500 | 525 [500–585] | 1144 [1028–1232] | 1500 [1280–1636] | 594 [555–648] |
| large-submodel | json+base64 | 10 | 500 | 540 [518–578] | 1138 [1021–1245] | 1456 [1376–1647] | 612 [573–651] |
| large-submodel | json+blob | 10 | 500 | 547 [509–594] | 1168 [1099–1221] | 1493 [1368–1639] | 625 [579–679] |

## Publish-latency ratio

The same per-run construction applied to the publish path. Read the sign before the magnitude: a ratio whose min–max range straddles 1.0, or whose sign flips between runs, is no effect. But a range sitting tight against 1.0 is not automatically agreement either — if the absolute latencies of that fixture are dominated by something common to both arms, the ratio is forced to 1.0 by construction. Check the absolutes in the table above before reading a 1.000 as a null.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | p50 | 10 | 1.010 [0.844–1.076] |
| small-property | p95 | 10 | 0.927 [0.675–1.268] |
| small-property | mean | 10 | 1.004 [0.800–1.178] |
| medium-submodel | p50 | 10 | 1.034 [0.985–1.267] |
| medium-submodel | p95 | 10 | 1.054 [0.915–1.322] |
| medium-submodel | mean | 10 | 1.052 [0.970–1.296] |
| large-submodel | p50 | 10 | 1.165 [1.088–1.301] |
| large-submodel | p95 | 10 | 1.533 [1.071–1.874] |
| large-submodel | mean | 10 | 1.241 [1.147–1.316] |

## Run constants

| Constant | Value |
|---|---|
| Host | dedicated Linux host (2 x 16 cores, 251 GiB, local NVMe SSD); go test natively on the host, other containers stopped for the campaign |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | 02144bf (tag eval-2026-12-16) |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-12-17 (campaign `eval-2026-12-16`, blocks
B1-encoding and B1-publish, run on a dedicated Linux host), covering all four
payload encodings (`json`, `json+string`, `json+base64`, `json+blob`). They
replace the laptop run of the same campaign, which git history keeps. Wire sizes
are exact and identical across all fifteen runs. They are 16 B smaller than in
campaign `eval-2026-12-15` on every fixture and mode, because the default
`changeType` vocabulary changed to the IDTA Discussion Paper's IRIs between the
two builds. The change of reporting granularity does not reach them: the
benchmark encodes pre-built events.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.4 / +12.8 / +14.3 %, `json+base64` +11.4 / +29.3 / +32.7 %,
`json+blob` +18.1 / +30.6 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper adds a constant 43 B over `json+base64` on
every fixture.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.15 / 1.27 / 1.25 to encode and 1.32 / 1.53 / 1.56 to
decode, `+base64` 1.20 / 1.39 / 1.36 and 1.36 / 1.65 / 1.68, `+blob` 1.22 / 1.39 /
1.37 and 1.41 / 1.62 / 1.66. The decode ratio exceeds the encode ratio in all 5 runs
of every cell and mode, so decoding is where the wrapped encodings cost most, and
every subscriber pays it while the producer encodes once.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 1.010 / 1.034 / 1.165 (small / medium / large). The small fixture shows no
difference (range 0.844-1.076, straddling 1.0, 6 of 10 runs above it). The medium
fixture is above `json` in 8 of 10 runs (range 0.985-1.267, median per-run difference +9 µs on
266 µs). On the large fixture `json+blob` is above `json` in all 10 runs, by
41-128 µs per run (median 79 µs on 464 µs), the cost of sending 7.2 kB more per message.
The p50 of every mode and run lies between 221 and 594 µs.

**Order balance of the publish rows.** The publishes alternate their mode order on
odd iterations, so `json` and `json+blob`, which sit first and last, are
position-balanced, and the quoted ratio is. `json+string` and `json+base64` always
sit in the middle slots, so their publish rows are not order-balanced.

## Validity

The runs used the run tree at tag `eval-2026-12-16` (adapter commit `02144bf`),
via the campaign runner with `-count=1` (no cached results in the logs). `go test`
ran natively on the host, and the broker ran in a container on the same host.
Each block ran once and green. The host's other containers were stopped for the
campaign, and a monitor checked every 5 s during each block for containers outside the measured stack and found none with CPU load. The benchmark encodes the wire payload of *pre-built*
events, so the adapter's change-stream reconstruction is never on its path.

