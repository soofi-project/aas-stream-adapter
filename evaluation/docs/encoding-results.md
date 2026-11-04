# Payload-encoding benchmark results

Wire size, encode/decode cost, and producer-to-broker publish latency of the adapter's payload encoding modes (those present in the result set; `json+blob` is the spec-mandated one). Measured with `evaluation/benchmark/`; regenerated, not hand-edited.

## Protocol

- **Runs loaded:** 5 carrying sizes, 5 carrying encode/decode throughput, 0 carrying publish latency.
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
| small-property | json | 490 | — | 5 |
| small-property | json+blob | 605 | +23.5% | 5 |
| medium-submodel | json | 3141 | — | 5 |
| medium-submodel | json+blob | 4141 | +31.8% | 5 |
| large-submodel | json | 21624 | — | 5 |
| large-submodel | json+blob | 28785 | +33.1% | 5 |

## Encode / decode cost

In-process micro-benchmark, no broker involved. Absolute figures scatter between runs — read the ratio table below for the comparison.

| Fixture | Mode | Stage | k | ns/op | MB/s | allocs/op |
|---|---|---|---:|---:|---:|---:|
| small-property | json | encode | 5 | 2658 [2548–2868] | 175.8 [162.9–183.4] | 34 [34–34] |
| small-property | json | decode | 5 | 4663 [4557–4880] | 100.2 [95.8–102.5] | 61 [61–61] |
| small-property | json+string | encode | 5 | 3300 [3093–3384] | 151.4 [147.7–161.6] | 37 [37–37] |
| small-property | json+string | decode | 5 | 6548 [6507–7083] | 76.3 [70.6–76.8] | 75 [75–75] |
| small-property | json+base64 | encode | 5 | 3362 [3294–3611] | 159.4 [148.4–162.7] | 38 [38–38] |
| small-property | json+base64 | decode | 5 | 6928 [6820–7349] | 77.4 [72.9–78.6] | 75 [75–75] |
| small-property | json+blob | encode | 5 | 3431 [3388–3536] | 168.2 [163.2–170.3] | 38 [38–38] |
| small-property | json+blob | decode | 5 | 7270 [7013–7664] | 79.4 [75.3–82.3] | 76 [76–76] |
| medium-submodel | json | encode | 5 | 21902 [21816–24311] | 136.8 [123.2–137.3] | 302 [302–302] |
| medium-submodel | json | decode | 5 | 28161 [27965–29314] | 106.4 [102.2–107.1] | 457 [457–457] |
| medium-submodel | json+string | encode | 5 | 27560 [27127–28993] | 123.2 [117.1–125.2] | 305 [305–305] |
| medium-submodel | json+string | decode | 5 | 46873 [45198–49190] | 72.5 [69.0–75.1] | 474 [474–474] |
| medium-submodel | json+base64 | encode | 5 | 29951 [29028–31727] | 130.5 [123.2–134.6] | 306 [306–306] |
| medium-submodel | json+base64 | decode | 5 | 46753 [46213–48669] | 83.6 [80.3–84.6] | 474 [474–474] |
| medium-submodel | json+blob | encode | 5 | 30582 [29221–31873] | 129.1 [123.9–135.1] | 306 [306–306] |
| medium-submodel | json+blob | decode | 5 | 48035 [45511–48555] | 82.2 [81.3–86.8] | 475 [475–475] |
| large-submodel | json | encode | 5 | 156941 [152477–161769] | 131.4 [127.5–135.2] | 2192 [2192–2192] |
| large-submodel | json | decode | 5 | 199095 [196790–216007] | 103.6 [95.5–104.8] | 3250 [3250–3250] |
| large-submodel | json+string | encode | 5 | 199589 [197756–217335] | 118.2 [108.6–119.3] | 2195 [2195–2195] |
| large-submodel | json+string | decode | 5 | 311980 [300430–342563] | 75.6 [68.9–78.5] | 3267 [3267–3267] |
| large-submodel | json+base64 | encode | 5 | 213695 [203134–221014] | 128.3 [124.0–134.9] | 2196 [2196–2196] |
| large-submodel | json+base64 | decode | 5 | 330184 [312136–351055] | 83.0 [78.1–87.8] | 3267 [3267–3267] |
| large-submodel | json+blob | encode | 5 | 211440 [207090–222271] | 129.8 [123.5–132.6] | 2196 [2196–2196] |
| large-submodel | json+blob | decode | 5 | 313245 [310962–339195] | 87.6 [80.9–88.3] | 3268 [3268–3268] |

## Encode/decode cost ratio

`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, never as the ratio of two medians. Machine load is common to both modes inside a run, so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens of percent between runs while these ratios do not. A value above 1.0 means `json+blob` costs more.

| Fixture | Statistic | k | json+blob / json |
|---|---|---:|---:|
| small-property | encode | 5 | 1.291 [1.233–1.330] |
| small-property | decode | 5 | 1.570 [1.456–1.585] |
| medium-submodel | encode | 5 | 1.359 [1.202–1.406] |
| medium-submodel | decode | 5 | 1.656 [1.604–1.730] |
| large-submodel | encode | 5 | 1.347 [1.283–1.426] |
| large-submodel | decode | 5 | 1.583 [1.440–1.704] |

## Producer-to-broker publish latency

_No latency rows in this result set — `TestPublishLatency` was not run, or ran without `BENCH_RUN=1` and silently skipped._

## Publish-latency ratio

_Not computable from this result set: no run carried both modes._

## Run constants

| Constant | Value |
|---|---|
| Host | _not recorded_ |
| Broker | confluentinc/confluent-local:7.5.0, single broker, testcontainers, acks=all |
| Repo commit | a75cf4c (committed after the run; see Validity) |
| Warm-up publishes per cell | 50 |
| Measured publishes per cell | 500 |

## How to read this

Five runs on 2026-08-28 of the in-process encode/decode micro-benchmark, which
covers all four payload encodings (`json`, `json+string`, `json+base64`,
`json+blob`). Wire sizes are exact and identical across the five runs.

**Wire size.** `json+blob` adds +23.5 / +31.8 / +33.1 % over `json` on the small,
medium and large fixture (490 / 3,141 / 21,624 B for `json`), approaching
base64's 33 % asymptote as the message grows. The object wrapper is nearly the
whole gap between `json+base64` and `json+blob`; `json+string` pays only the
JSON-escaping cost.

**Encode/decode cost.** Against `json`, `json+blob` costs 1.29 / 1.36 / 1.35x to
encode and 1.57 / 1.66 / 1.58x to decode (medians of per-run ratios, k = 5).
Decode is consistently the more expensive stage, with every range entirely above
1.0, so a producer that publishes once still leaves every subscriber paying the
larger cost. Absolute ns/op scatter between runs; quote the ratios.

**Publish latency is not part of this run.** `TestPublishLatency` was not re-run
after the per-commit correlation identifier was added to the wire format
(2026-08-15), which changed the wire sizes, so this report has no latency rows. The last measurement (`json` vs. `json+blob` only, k = 10, sizes
464 / 3,115 / 21,598 B, before that identifier) is kept as `encoding-results-20260811.md`, with its own
interpretation; it is a measurement of the earlier encoder revision and is not
comparable cell by cell with the tables above.

## Validity

The runs started at 09:01 local on 2026-08-28, from the working tree that commit
`a75cf4c` (09:19 local) then committed, so the commit constant names the commit
that contains the measured code, not a build that existed during the run. The
benchmark encodes the wire payload of *pre-built* events, so the adapter's
change-stream reconstruction is never on its path.

