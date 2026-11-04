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
| small-property | json | 464 | — | 15 |
| small-property | json+blob | 579 | +24.8% | 15 |
| medium-submodel | json | 3115 | — | 15 |
| medium-submodel | json+blob | 4115 | +32.1% | 15 |
| large-submodel | json | 21598 | — | 15 |
| large-submodel | json+blob | 28759 | +33.2% | 15 |

## Encode / decode cost

In-process micro-benchmark, no broker involved. Absolute figures scatter between runs — read the ratio table below for the comparison.

| Fixture | Mode | Stage | k | ns/op | MB/s | allocs/op |
|---|---|---|---:|---:|---:|---:|
| small-property | json | encode | 5 | 2773 [2665–2814] | 159.6 [157.3–166.0] | 34 [34–34] |
| small-property | json | decode | 5 | 4734 [4525–4934] | 93.5 [89.7–97.8] | 60 [60–60] |
| small-property | json+blob | encode | 5 | 3516 [3386–3618] | 157.0 [152.6–163.1] | 38 [38–38] |
| small-property | json+blob | decode | 5 | 7271 [6906–7390] | 75.9 [74.7–80.0] | 75 [75–75] |
| medium-submodel | json | encode | 5 | 22891 [22053–23394] | 129.8 [127.0–134.7] | 302 [302–302] |
| medium-submodel | json | decode | 5 | 29799 [29101–30599] | 99.7 [97.1–102.1] | 456 [456–456] |
| medium-submodel | json+blob | encode | 5 | 30667 [29516–33977] | 128.0 [115.5–133.0] | 306 [306–306] |
| medium-submodel | json+blob | decode | 5 | 48819 [45749–50926] | 80.4 [77.1–85.8] | 474 [474–474] |
| large-submodel | json | encode | 5 | 165500 [161724–168492] | 124.5 [122.2–127.4] | 2192 [2192–2192] |
| large-submodel | json | decode | 5 | 205974 [198106–212439] | 100.0 [97.0–104.0] | 3249 [3249–3249] |
| large-submodel | json+blob | encode | 5 | 219622 [214789–226391] | 124.9 [121.1–127.7] | 2196 [2196–2196] |
| large-submodel | json+blob | decode | 5 | 324871 [311091–329047] | 84.4 [83.4–88.2] | 3267 [3267–3267] |

## Encode/decode cost ratio

`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, never as the ratio of two medians. Machine load is common to both modes inside a run, so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens of percent between runs while these ratios do not. A value above 1.0 means `json+blob` costs more.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | encode | 5 | 1.249 [1.221–1.335] |
| small-property | decode | 5 | 1.524 [1.459–1.565] |
| medium-submodel | encode | 5 | 1.338 [1.314–1.524] |
| medium-submodel | decode | 5 | 1.640 [1.535–1.729] |
| large-submodel | encode | 5 | 1.340 [1.298–1.378] |
| large-submodel | decode | 5 | 1.570 [1.540–1.592] |

## Producer-to-broker publish latency

Encode + network write + broker ack, against a single-broker Kafka testcontainer with `acks=all`. Each repeat contributes its own percentiles over the measured publishes; the cells below are the median of those across repeats.

| Fixture | Mode | k | ops/run | p50 (µs) | p95 (µs) | p99 (µs) | mean (µs) |
|---|---|---:|---:|---:|---:|---:|---:|
| small-property | json | 10 | 500 | 618 [599–718] | 1406 [1264–1998] | 2239 [1695–3340] | 724 [678–922] |
| small-property | json+blob | 10 | 500 | 620 [605–717] | 1397 [1261–1947] | 2275 [1769–3003] | 722 [691–897] |
| medium-submodel | json | 10 | 500 | 588 [578–868] | 1162 [1054–1961] | 1767 [1263–3257] | 644 [611–999] |
| medium-submodel | json+blob | 10 | 500 | 601 [584–1010] | 1149 [1067–2140] | 1736 [1328–3714] | 691 [662–1092] |
| large-submodel | json | 10 | 500 | 44124 [44059–44199] | 48192 [48035–48315] | 49044 [48632–49599] | 44601 [44469–44725] |
| large-submodel | json+blob | 10 | 500 | 44106 [44082–44189] | 48230 [48157–48355] | 49103 [48734–50936] | 44621 [44562–44804] |

## Publish-latency ratio

The same per-run construction applied to the publish path. Read the sign before the magnitude: a ratio whose min–max range straddles 1.0, or whose sign flips between runs, is no effect. But a range sitting tight against 1.0 is not automatically agreement either — if the absolute latencies of that fixture are dominated by something common to both arms, the ratio is forced to 1.0 by construction. Check the absolutes in the table above before reading a 1.000 as a null.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | p50 | 10 | 1.011 [0.948–1.037] |
| small-property | p95 | 10 | 0.995 [0.894–1.108] |
| small-property | mean | 10 | 1.013 [0.948–1.057] |
| medium-submodel | p50 | 10 | 1.024 [1.009–1.164] |
| medium-submodel | p95 | 10 | 1.033 [0.868–1.100] |
| medium-submodel | mean | 10 | 1.073 [1.026–1.151] |
| large-submodel | p50 | 10 | 1.000 [0.999–1.003] |
| large-submodel | p95 | 10 | 1.001 [0.997–1.006] |
| large-submodel | mean | 10 | 1.001 [0.997–1.006] |

## Run constants

| Constant | Value |
|---|---|
| Host | _not recorded_ |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | cadaa63 |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

The ten publish-latency runs were collected in two independent sets of five.
Set A came first; its `medium-submodel` rows suggested a small effect, which on
five runs alone is a hypothesis, not a result. Set B was then run separately to
test it. Both sets are folded into the tables above, so the k = 10 cells are not
ten runs of a single sitting — and the confirmation is stated per fixture below
rather than inferred from the merged ratio.

**`medium-submodel`: a small producer-side cost, confirmed.** `json+blob` is
slower in **10 of 10** runs on both p50 and the mean — 5/5 in each set
separately. Median +2.4 % on p50, +7.3 % on the mean. This is not the run-to-run
noise the other two fixtures show, and it survived the one test that matters: it
was predicted from set A and reproduced in set B.

The magnitude is what the micro-benchmark predicts. The measured encode
difference at this fixture is +7.8 µs (22.9 µs → 30.7 µs), against a ~584 µs
round trip — about +1.3 %. The observed +2.4 % is the same order, with the extra
1000 wire bytes plausibly making up the rest. So the producer-side cost is the
encode cost becoming visible, not a separate broker effect.

**`small-property`: no detectable difference.** 7 of 10 runs above 1.0 on p50,
6 of 10 on the mean, with the range straddling 1.0 in both sets. Consistent with
the prediction: the encode difference here is 0.7 µs against a ~615 µs round
trip, i.e. 0.1 % — far below what this setup can resolve.

**`large-submodel`: not measurable, and that is the awkward part.** Its p50 sits
at ~44 ms against ~0.6 ms for `medium` — a factor of 70 for 7× the message size,
stable to ±0.1 % across all ten runs. A distribution that tight around a round
number is the profile of a timer, not of a bandwidth limit; the leading
**unverified** hypothesis is Nagle against the 40 ms delayed ACK, the large
message being the only one that spans several TCP segments.

This matters more than a stray artifact would. `large` is precisely where the
producer-side effect should be **largest** — its encode difference is +54 µs,
which against a plausible unstalled round trip of a few hundred µs would be a
double-digit percentage. The 40 ms constant buries it, and both arms equally, so
the ratio is forced to 1.000 by construction. Read `1.000 [0.999–1.003]` as
saturation, not as agreement, and do not quote the absolute latency of this row
at all.

## What this supports

The producer-side cost of `json+blob` is **real but small at realistic message
sizes, and it grows with payload size** — it is the encode cost, and a broker
round trip is large enough to hide it below a few kB. It is not zero, and the
earlier reading of "the modes are indistinguishable on the publish path" was an
artifact of five runs and one saturated fixture.

The dominant cost remains the consumer's: decode is a consistent **1.52–1.64×**
across all three fixtures, with every range entirely above 1.0. Together with
the +24.8 / +32.1 / +33.2 % wire-size overhead, that is where the Blob mapping
is actually paid for.

## Validity

The run constant names `cadaa63` (committed 2026-08-11 15:40 local). The five
throughput runs (15:00) and the first set of five latency runs (15:15-15:20) ran
on the working tree that led to that commit, before it; the second latency set
(17:07-17:12) ran after it. The figures
still hold: the benchmark encodes the wire payload of *pre-built* events and
measures producer-to-broker publish latency, so the adapter's change-stream
reconstruction — the code the event-content and identity changes touched — is
never on its path.

