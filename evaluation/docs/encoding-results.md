# Payload-encoding benchmark results

Wire size, encode/decode cost, and producer-to-broker publish latency of the adapter's two payload encoding modes (`json` vs. `json+blob`). Measured with `evaluation/benchmark/`; regenerated, not hand-edited.

## Protocol

- **Runs loaded:** 10 carrying sizes, 5 carrying encode/decode throughput, 5 carrying publish latency.
  Size+throughput and size+latency come from two different entry points (`TestEncodingComparison` and `TestPublishLatency`), so the counts differ by design.
- **Sizes are exact**, not medians. They are deterministic to the byte; the aggregator fails rather than reporting a median if repeats disagree.
- **Every timing cell is the median over its k repeats**, with the min–max range in brackets. A cell resting on a single value prints that value bare: a zero-width range would suggest a dispersion that was never measured. A cell with nothing behind it prints `—` rather than a zero, which would read as a measurement.
  The k column counts the runs that contributed to the row. A statistic whose value was unusable in some run (a degenerate zero or NaN) is reduced from fewer values than k, and its bracket shows the range of those that survived.
- **Ratios are per-run first**, then reduced across runs. See the ratio tables.
- **The two publish-latency modes are measured interleaved**, one publish per mode per iteration, with the order alternating on odd iterations. Measuring the modes one arm after the other puts any drift over the run systematically on the second arm — and the expected finding here is *no* difference, which is exactly the case a systematic order effect would fake.
- **Publish latency per run and cell:** 50 warm-up publishes discarded, 500 measured.

## Wire size

Exact byte counts of the encoded message value. Deterministic: identical in every repeat.

| Fixture | Mode | Bytes | Overhead vs. json | k |
|---|---|---:|---:|---:|
| small-property | json | 464 | — | 10 |
| small-property | json+blob | 579 | +24.8% | 10 |
| medium-submodel | json | 3115 | — | 10 |
| medium-submodel | json+blob | 4115 | +32.1% | 10 |
| large-submodel | json | 21598 | — | 10 |
| large-submodel | json+blob | 28759 | +33.2% | 10 |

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
| small-property | json | 5 | 500 | 615 [599–640] | 1467 [1264–1531] | 2249 [1982–3001] | 719 [684–733] |
| small-property | json+blob | 5 | 500 | 611 [605–632] | 1366 [1261–1510] | 2214 [1952–2914] | 709 [691–741] |
| medium-submodel | json | 5 | 500 | 584 [578–598] | 1196 [1054–1298] | 1842 [1263–2784] | 623 [612–661] |
| medium-submodel | json+blob | 5 | 500 | 595 [584–612] | 1116 [1067–1185] | 1722 [1328–1737] | 676 [662–693] |
| large-submodel | json | 5 | 500 | 44135 [44089–44199] | 48220 [48035–48315] | 49335 [48632–49599] | 44657 [44469–44725] |
| large-submodel | json+blob | 5 | 500 | 44101 [44082–44141] | 48216 [48172–48317] | 49063 [48788–49586] | 44576 [44562–44661] |

## Publish-latency ratio

The same per-run construction applied to the publish path. This is the table that decides whether the modes are distinguishable at the producer: read the sign, not the magnitude. A ratio whose min–max range straddles 1.0, or whose sign flips between runs, is no effect.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | p50 | 5 | 1.000 [0.948–1.018] |
| small-property | p95 | 5 | 0.992 [0.894–1.039] |
| small-property | mean | 5 | 0.993 [0.948–1.030] |
| medium-submodel | p50 | 5 | 1.024 [1.009–1.029] |
| medium-submodel | p95 | 5 | 0.986 [0.868–1.059] |
| medium-submodel | mean | 5 | 1.062 [1.026–1.131] |
| large-submodel | p50 | 5 | 0.999 [0.999–1.000] |
| large-submodel | p95 | 5 | 1.000 [0.997–1.006] |
| large-submodel | mean | 5 | 0.998 [0.997–1.002] |

## Run constants

| Constant | Value |
|---|---|
| Host | Windows 11, Rancher Desktop / WSL2 Docker; benchmark process on the host |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | 222a3e0 |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

**`large-submodel` is not quotable as an absolute.** Its p50 sits at ~44 ms
against ~0.6 ms for `medium` — a factor of 70 for 7x the message size, and
stable to ±0.1 % across runs. A distribution that tight around a round number
is the profile of a timer, not of a bandwidth limit; the leading (unverified)
hypothesis is Nagle against the 40 ms delayed ACK, the large message being the
only one that spans several TCP segments. That is a property of the
client/loopback stack, not a broker or encoding cost. Its ratio row is
correspondingly the *least* informative in the table, not the most: a constant
floor common to both arms forces the ratio to 1.0 by construction, so
`1.000 [0.999–1.000]` is saturation, not agreement.

**`medium-submodel` is a candidate, not a result.** Its p50 and mean ratios lie
entirely above 1.0 (+0.9 to +2.9 % and +2.6 to +13.1 %), which by the rule
stated above is an effect. But it holds on one of three fixtures: `small` shows
no effect, and `large` could not show one if it existed. Do not quote it before
a second set of runs reproduces it.

**What the table does support** is the null on the producer path, and it is the
point: the ~0.7 µs encode difference is invisible behind a ~600 µs broker round
trip. The base64 cost is real but sits at the consumer, where the decode ratio
above is a consistent 1.52–1.64x.

