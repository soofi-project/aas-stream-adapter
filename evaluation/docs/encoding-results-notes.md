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
