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
| small-property | json | encode | 5 | 4025 [3985–4035] | 154.0 [153.6–155.6] | 49 [49–49] |
| small-property | json | decode | 5 | 6861 [6741–7208] | 90.3 [86.0–92.0] | 89 [89–89] |
| small-property | json+string | encode | 5 | 4472 [4408–6141] | 145.9 [106.2–148.0] | 52 [52–52] |
| small-property | json+string | decode | 5 | 9100 [9018–9357] | 71.7 [69.7–72.3] | 103 [103–103] |
| small-property | json+base64 | encode | 5 | 4620 [4600–5398] | 149.0 [127.6–149.7] | 53 [53–53] |
| small-property | json+base64 | decode | 5 | 9328 [9088–9613] | 73.8 [71.6–75.8] | 103 [103–103] |
| small-property | json+blob | encode | 5 | 4846 [4776–5540] | 150.5 [131.7–152.8] | 53 [53–53] |
| small-property | json+blob | decode | 5 | 9796 [9391–11100] | 74.5 [65.7–77.7] | 104 [104–104] |
| medium-submodel | json | encode | 5 | 24773 [23936–25631] | 126.5 [122.2–130.9] | 312 [312–312] |
| medium-submodel | json | decode | 5 | 32411 [32148–33400] | 96.7 [93.8–97.4] | 476 [476–476] |
| medium-submodel | json+string | encode | 5 | 31321 [30785–32424] | 112.8 [109.0–114.8] | 315 [315–315] |
| medium-submodel | json+string | decode | 5 | 55325 [51931–57863] | 63.9 [61.1–68.0] | 493 [493–493] |
| medium-submodel | json+base64 | encode | 5 | 33360 [31641–33695] | 121.3 [120.1–127.9] | 316 [316–316] |
| medium-submodel | json+base64 | decode | 5 | 53419 [51947–54189] | 75.7 [74.7–77.9] | 493 [493–493] |
| medium-submodel | json+blob | encode | 5 | 33175 [32322–35101] | 123.2 [116.4–126.4] | 316 [316–316] |
| medium-submodel | json+blob | decode | 5 | 51697 [50867–52613] | 79.0 [77.7–80.3] | 494 [494–494] |
| large-submodel | json | encode | 5 | 170048 [165414–175503] | 122.1 [118.3–125.5] | 2202 [2202–2202] |
| large-submodel | json | decode | 5 | 212772 [211559–216160] | 97.6 [96.0–98.1] | 3269 [3269–3269] |
| large-submodel | json+string | encode | 5 | 213220 [210835–221174] | 111.3 [107.3–112.6] | 2205 [2205–2205] |
| large-submodel | json+string | decode | 5 | 338104 [328970–348972] | 70.2 [68.0–72.1] | 3286 [3286–3286] |
| large-submodel | json+base64 | encode | 5 | 225299 [218149–243804] | 122.3 [113.0–126.3] | 2206 [2206–2206] |
| large-submodel | json+base64 | decode | 5 | 354595 [348697–377695] | 77.7 [72.9–79.0] | 3286 [3286–3286] |
| large-submodel | json+blob | encode | 5 | 233565 [220245–256621] | 118.1 [107.5–125.3] | 2206 [2206–2206] |
| large-submodel | json+blob | decode | 5 | 338064 [320194–360848] | 81.6 [76.5–86.2] | 3287 [3287–3287] |

## Encode/decode cost ratio

`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, never as the ratio of two medians. Machine load is common to both modes inside a run, so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens of percent between runs while these ratios do not. A value above 1.0 means `json+blob` costs more.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | encode | 5 | 1.216 [1.185–1.381] |
| small-property | decode | 5 | 1.453 [1.354–1.540] |
| medium-submodel | encode | 5 | 1.371 [1.261–1.414] |
| medium-submodel | decode | 5 | 1.582 [1.547–1.623] |
| large-submodel | encode | 5 | 1.362 [1.326–1.462] |
| large-submodel | decode | 5 | 1.598 [1.505–1.669] |

## Producer-to-broker publish latency

Encode + network write + broker ack, against a single-broker Kafka testcontainer with `acks=all`. Each repeat contributes its own percentiles over the measured publishes; the cells below are the median of those across repeats.

| Fixture | Mode | k | ops/run | p50 (µs) | p95 (µs) | p99 (µs) | mean (µs) |
|---|---|---:|---:|---:|---:|---:|---:|
| small-property | json | 10 | 500 | 575 [536–913] | 1200 [1076–1900] | 2290 [1511–2779] | 641 [600–990] |
| small-property | json+string | 10 | 500 | 568 [543–920] | 1178 [1109–1842] | 2051 [1544–2683] | 632 [600–982] |
| small-property | json+base64 | 10 | 500 | 577 [543–908] | 1198 [1102–2014] | 2191 [1515–2537] | 629 [593–978] |
| small-property | json+blob | 10 | 500 | 573 [539–894] | 1238 [1144–1916] | 2175 [1713–3092] | 657 [589–989] |
| medium-submodel | json | 10 | 500 | 552 [516–683] | 1111 [1028–1520] | 1532 [1282–2086] | 593 [505–808] |
| medium-submodel | json+string | 10 | 500 | 565 [525–713] | 1137 [1068–1525] | 1796 [1339–2588] | 626 [565–827] |
| medium-submodel | json+base64 | 10 | 500 | 571 [525–700] | 1170 [1082–1576] | 1750 [1516–2843] | 634 [562–818] |
| medium-submodel | json+blob | 10 | 500 | 567 [525–717] | 1178 [1067–1522] | 1604 [1323–3069] | 654 [549–834] |
| large-submodel | json | 10 | 500 | 44026 [44000–44186] | 47008 [45481–48944] | 48787 [48206–51849] | 44197 [44124–44569] |
| large-submodel | json+string | 10 | 500 | 44068 [44009–44151] | 47507 [45099–49090] | 49429 [47790–51543] | 44250 [44096–44507] |
| large-submodel | json+base64 | 10 | 500 | 44078 [44022–44148] | 47712 [45276–49046] | 49294 [48095–52621] | 44270 [44133–44513] |
| large-submodel | json+blob | 10 | 500 | 44041 [44009–44176] | 47481 [45140–49313] | 48938 [47717–51964] | 44234 [44099–44541] |

## Publish-latency ratio

The same per-run construction applied to the publish path. Read the sign before the magnitude: a ratio whose min–max range straddles 1.0, or whose sign flips between runs, is no effect. But a range sitting tight against 1.0 is not automatically agreement either — if the absolute latencies of that fixture are dominated by something common to both arms, the ratio is forced to 1.0 by construction. Check the absolutes in the table above before reading a 1.000 as a null.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | p50 | 10 | 0.989 [0.971–1.006] |
| small-property | p95 | 10 | 1.014 [0.895–1.185] |
| small-property | mean | 10 | 1.006 [0.939–1.049] |
| medium-submodel | p50 | 10 | 1.025 [1.002–1.074] |
| medium-submodel | p95 | 10 | 1.008 [0.963–1.139] |
| medium-submodel | mean | 10 | 1.073 [1.015–1.119] |
| large-submodel | p50 | 10 | 1.000 [0.999–1.004] |
| large-submodel | p95 | 10 | 1.003 [0.990–1.011] |
| large-submodel | mean | 10 | 1.000 [0.998–1.006] |

## Run constants

| Constant | Value |
|---|---|
| Host | _not recorded_ |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | 78eeaf0 |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

Five runs of the in-process encode/decode micro-benchmark and ten runs of the
publish-latency benchmark on 2026-11-16, covering all four payload encodings
(`json`, `json+string`, `json+base64`, `json+blob`). Wire sizes are exact and
identical across all fifteen runs. They are larger than in the 2026-08-28 set
(`json`: 650 / 3,285 / 21,768 B against 490 / 3,141 / 21,624 B) because the
encoder revision changed in between, so the two sets are not comparable cell by
cell.

**Wire size.** Over `json` on the small, medium and large fixture:
`json+string` adds +5.2 / +12.8 / +14.3 %, `json+base64` +11.1 / +29.1 / +32.7 %,
`json+blob` +17.7 / +30.4 / +32.9 %, approaching base64's 33 % asymptote as the
message grows. The object wrapper is nearly the whole gap between `json+base64`
and `json+blob` on the large fixture. The `+string` and `+base64` sizes were previously
derivable only from `bytes_per_op` of the throughput runs: `computeSizes` recorded
only `json` and `json+blob` until 2026-11-16, when it was extended to all modes.

**Encode/decode cost.** Medians of per-run ratios against `json` (k = 5, small /
medium / large): `+string` 1.11 / 1.28 / 1.25 to encode and 1.34 / 1.71 / 1.56 to
decode, `+base64` 1.15 / 1.32 / 1.36 and 1.35 / 1.62 / 1.67, `+blob` 1.22 / 1.37 /
1.36 and 1.45 / 1.58 / 1.60. Decode exceeds encode in at least 4 of the 5 runs in
every cell (`+blob`: 5, 5, 5), so decode is the more expensive stage and every
subscriber pays it while the producer encodes once. A first set the same day,
taken while other stacks were live in the Docker VM, had ranges about five times
wider (for example 1.13-1.91 for `+blob` encode on the large fixture) and showed
decode above encode in only 2-5 of 5 runs. It was discarded in favour of this
isolated set.

**Publish latency.** `json+blob` over `json`, median of per-run ratios, k = 10:
p50 0.989 / 1.025 / 1.000 (small / medium / large). The medium fixture is slower
in the median (range 1.002-1.074), the small and large fixture show no
detectable difference. The large fixture sits at ~44 ms for every mode, a
saturation floor of the single-broker setup, so its ratio of 1.000 says nothing
about the encoder. The earlier +2.4 % on the medium fixture
(`encoding-results-20260811.md`) was measured on the previous encoder revision.

## Validity

The runs used the tree of tag `eval-2026-11` outside `evaluation/docs`, plus an
uncommitted change to `evaluation/benchmark/compare_test.go` (sizes for all four
modes). The commit constant therefore names the base commit, not the exact code.
The benchmark encodes the wire payload of *pre-built* events, so the adapter's
change-stream reconstruction is never on its path. No other stack was live in the
Docker VM during these runs (the `soofi-agent` and `aas-owl-bridge` stacks were
stopped), and `-count=1` was set.

