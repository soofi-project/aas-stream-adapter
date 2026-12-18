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
