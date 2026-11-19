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
change-stream reconstruction is never on its path. Only three idle containers (gitea-arms, ansible,
buildkit) were live in the Docker VM during these runs (the `soofi-agent` and
`aas-owl-bridge` stacks were stopped), and `-count=1` was set.
