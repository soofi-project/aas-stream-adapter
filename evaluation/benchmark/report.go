// Loading a curated results directory and rendering it as Markdown.
//
// Follows evaluation/writepath/report.go: LoadResults refuses to skip a file
// it cannot parse, the tables carry the per-cell k, and a protocol note states
// what is a median of what before any number is quotable out of context.

package benchmark

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// LoadResults reads every *.json in dir as a Result. A file that does not
// parse is an error rather than a skip: a malformed run in the curated set
// must not silently vanish from the report.
func LoadResults(dir string) ([]Result, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, fmt.Errorf("benchmark: list %s: %w", dir, err)
	}
	results := make([]Result, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("benchmark: read %s: %w", path, err)
		}
		var r Result
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("benchmark: parse %s: %w", path, err)
		}
		if len(r.Sizes) == 0 && len(r.Throughputs) == 0 && len(r.Latencies) == 0 {
			return nil, fmt.Errorf("benchmark: %s: no sizes, throughputs or latencies — not a benchmark result", path)
		}
		results = append(results, r)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("benchmark: no result JSONs in %s", dir)
	}
	return results, nil
}

// ReportConstants are the facts the report needs that the result JSONs do not
// carry, supplied by the caller.
type ReportConstants struct {
	Host   string
	Broker string
	Commit string
	Warmup string
	Ops    string
	Notes  string
}

// RenderReport renders the full Markdown report from a set of runs.
func RenderReport(results []Result, c ReportConstants) (string, error) {
	aggs, err := Aggregate(results)
	if err != nil {
		return "", err
	}

	var sb strings.Builder
	sb.WriteString("# Payload-encoding benchmark results\n\n")
	sb.WriteString("Wire size, encode/decode cost, and producer-to-broker publish latency of the ")
	sb.WriteString("adapter's payload encoding modes (those present in the result set; `json+blob` is the spec-mandated one). Measured with ")
	sb.WriteString("`evaluation/benchmark/`; regenerated, not hand-edited.\n\n")

	sb.WriteString(renderProtocol(aggs, c))
	sb.WriteString(renderSizeTable(aggs.Sizes))
	sb.WriteString(renderThroughputTable(aggs.Throughputs))
	sb.WriteString(renderRatioTable("Encode/decode cost ratio", aggs.ThroughputRatios,
		"`json+blob` ns/op over `json` ns/op, computed **within each run and then reduced**, "+
			"never as the ratio of two medians. Machine load is common to both modes inside a run, "+
			"so it cancels in the per-run ratio; the absolute ns/op figures below scatter by tens "+
			"of percent between runs while these ratios do not. A value above 1.0 means `json+blob` "+
			"costs more.\n\n"))
	sb.WriteString(renderLatencyTable(aggs.Latencies))
	sb.WriteString(renderRatioTable("Publish-latency ratio", aggs.LatencyRatios,
		"The same per-run construction applied to the publish path. Read the sign before the "+
			"magnitude: a ratio whose min–max range straddles 1.0, or whose sign flips between "+
			"runs, is no effect. But a range sitting tight against 1.0 is not automatically "+
			"agreement either — if the absolute latencies of that fixture are dominated by "+
			"something common to both arms, the ratio is forced to 1.0 by construction. Check "+
			"the absolutes in the table above before reading a 1.000 as a null.\n\n"))
	sb.WriteString(renderConstants(c))
	return sb.String(), nil
}

// renderProtocol states k and what is a median of what before the tables, so
// no figure below can be quoted without its protocol.
func renderProtocol(a Aggregates, c ReportConstants) string {
	var sb strings.Builder
	sb.WriteString("## Protocol\n\n")
	fmt.Fprintf(&sb, "- **Runs loaded:** %d carrying sizes, %d carrying encode/decode throughput, %d carrying publish latency.\n",
		a.SizeRuns, a.ThroughputRuns, a.LatencyRuns)
	sb.WriteString("  Size+throughput and size+latency come from two different entry points " +
		"(`TestEncodingComparison` and `TestPublishLatency`), so the counts differ by design.\n")
	sb.WriteString("- **Sizes are exact**, not medians. They are deterministic to the byte; " +
		"the aggregator fails rather than reporting a median if repeats disagree.\n")
	sb.WriteString("- **Every timing cell is the median over its k repeats**, with the min–max " +
		"range in brackets. A cell resting on a single value prints that value bare: a " +
		"zero-width range would suggest a dispersion that was never measured. A cell with " +
		"nothing behind it prints `—` rather than a zero, which would read as a measurement.\n")
	sb.WriteString("  The k column counts the runs that contributed to the row. A statistic " +
		"whose value was unusable in some run (a degenerate zero or NaN) is reduced from " +
		"fewer values than k, and its bracket shows the range of those that survived.\n")
	sb.WriteString("- **Ratios are per-run first**, then reduced across runs. See the ratio tables.\n")
	sb.WriteString("- **The two publish-latency modes are measured interleaved**, one publish per " +
		"mode per iteration, with the order alternating on odd iterations. Measuring the modes " +
		"one arm after the other puts any drift over the run systematically on the second arm, " +
		"which at this effect size would be indistinguishable from the effect itself. The " +
		"interleaving is what makes a single-digit-percent difference here worth reading at all.\n")
	if c.Warmup != "" || c.Ops != "" {
		fmt.Fprintf(&sb, "- **Publish latency per run and cell:** %s warm-up publishes discarded, %s measured.\n",
			orDash(c.Warmup), orDash(c.Ops))
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderSizeTable(rows []SizeAggregate) string {
	var sb strings.Builder
	sb.WriteString("## Wire size\n\n")
	if len(rows) == 0 {
		sb.WriteString("_No size rows in this result set._\n\n")
		return sb.String()
	}
	sb.WriteString("Exact byte counts of the encoded message value. Deterministic: " +
		"identical in every repeat.\n\n")
	sb.WriteString("| Fixture | Mode | Bytes | Overhead vs. json | k |\n")
	sb.WriteString("|---|---|---:|---:|---:|\n")
	for _, r := range rows {
		overhead := "—"
		if r.OverheadPct != 0 {
			overhead = fmt.Sprintf("+%.1f%%", r.OverheadPct)
		}
		fmt.Fprintf(&sb, "| %s | %s | %d | %s | %d |\n", r.Fixture, r.Mode, r.Bytes, overhead, r.Repeats)
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderThroughputTable(rows []ThroughputAggregate) string {
	var sb strings.Builder
	sb.WriteString("## Encode / decode cost\n\n")
	if len(rows) == 0 {
		sb.WriteString("_No throughput rows in this result set._\n\n")
		return sb.String()
	}
	sb.WriteString("In-process micro-benchmark, no broker involved. Absolute figures scatter " +
		"between runs — read the ratio table below for the comparison.\n\n")
	sb.WriteString("| Fixture | Mode | Stage | k | ns/op | MB/s | allocs/op |\n")
	sb.WriteString("|---|---|---|---:|---:|---:|---:|\n")
	for _, r := range rows {
		fmt.Fprintf(&sb, "| %s | %s | %s | %d | %s | %s | %s |\n",
			r.Fixture, r.Mode, r.Stage, r.Repeats,
			formatSpread(r.NsPerOp, 0),
			formatSpread(r.MBs, 1),
			formatSpread(r.AllocsPerOp, 0))
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderLatencyTable(rows []LatencyAggregate) string {
	var sb strings.Builder
	sb.WriteString("## Producer-to-broker publish latency\n\n")
	if len(rows) == 0 {
		sb.WriteString("_No latency rows in this result set — `TestPublishLatency` was not run, " +
			"or ran without `BENCH_RUN=1` and silently skipped._\n\n")
		return sb.String()
	}
	sb.WriteString("Encode + network write + broker ack, against a single-broker Kafka " +
		"testcontainer with `acks=all`. Each repeat contributes its own percentiles over " +
		"the measured publishes; the cells below are the median of those across repeats.\n\n")
	sb.WriteString("| Fixture | Mode | k | ops/run | p50 (µs) | p95 (µs) | p99 (µs) | mean (µs) |\n")
	sb.WriteString("|---|---|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rows {
		fmt.Fprintf(&sb, "| %s | %s | %d | %d | %s | %s | %s | %s |\n",
			r.Fixture, r.Mode, r.Repeats, r.Ops,
			formatSpread(r.P50Us, 0),
			formatSpread(r.P95Us, 0),
			formatSpread(r.P99Us, 0),
			formatSpread(r.MeanUs, 0))
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderRatioTable(title string, rows []RatioAggregate, note string) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "## %s\n\n", title)
	if len(rows) == 0 {
		sb.WriteString("_Not computable from this result set: no run carried both modes._\n\n")
		return sb.String()
	}
	sb.WriteString(note)
	sb.WriteString("| Fixture | Statistic | k | json+blob / json |\n")
	sb.WriteString("|---|---|---:|---:|\n")
	for _, r := range rows {
		fmt.Fprintf(&sb, "| %s | %s | %d | %s |\n", r.Fixture, r.Stage, r.Repeats,
			formatSpread(r.Ratio, 3))
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderConstants(c ReportConstants) string {
	var sb strings.Builder
	sb.WriteString("## Run constants\n\n")
	sb.WriteString("| Constant | Value |\n|---|---|\n")
	for _, row := range [][2]string{
		{"Host", c.Host},
		{"Broker", c.Broker},
		{"Repo commit", c.Commit},
		{"Warm-up publishes per cell", c.Warmup},
		{"Measured publishes per cell", c.Ops},
	} {
		fmt.Fprintf(&sb, "| %s | %s |\n", row[0], orNotRecorded(row[1]))
	}
	sb.WriteString("\n")
	if c.Notes != "" {
		sb.WriteString(c.Notes)
		sb.WriteString("\n\n")
	}
	return sb.String()
}

// formatSpread branches on how many repeats actually fed the statistic, not on
// Min == Max. Equal bounds over several repeats are a signal in their own right
// — most often the same result file counted twice — and printing them bare
// would read as "one measurement" instead of "these agreed".
//
// A statistic with nothing behind it prints as "—" rather than as its zero
// value: an uncomputable ratio rendered as 0.000 reads as a measured ratio of
// zero, which is a far stronger claim than "not computable".
func formatSpread(s FloatSpread, decimals int) string {
	one := fmt.Sprintf("%%.%df", decimals)
	switch {
	case s.Count == 0:
		return "—"
	case s.Count == 1:
		return fmt.Sprintf(one, s.Median)
	default:
		return fmt.Sprintf(one+" ["+one+"–"+one+"]", s.Median, s.Min, s.Max)
	}
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

func orNotRecorded(s string) string {
	if s == "" {
		return "_not recorded_"
	}
	return s
}
