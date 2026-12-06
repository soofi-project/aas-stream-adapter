package writepath

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

// UnmarshalJSON reads the millisecond wire form written by MarshalJSON back
// into a CellResult. Without it the aggregator would silently read zeros:
// the wire field names (p50_ms) do not match the struct's (P50), so encoding/json
// would drop every latency.
func (c *CellResult) UnmarshalJSON(data []byte) error {
	var w cellJSON
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*c = CellResult{
		Concurrency: w.Concurrency,
		Ops:         w.Ops,
		Errors:      w.Errors,
		P50:         msToDuration(w.P50Ms),
		P95:         msToDuration(w.P95Ms),
		P99:         msToDuration(w.P99Ms),
		Throughput:  w.Throughput,
		Duration:    time.Duration(w.DurationSec * float64(time.Second)),
	}
	return nil
}

func msToDuration(ms float64) time.Duration {
	return time.Duration(ms * float64(time.Millisecond))
}

// LoadResults reads every *.json in dir as a Result. Files that do not parse
// as a Result are an error rather than a skip: a malformed run in the curated
// set must not silently vanish from the report.
func LoadResults(dir string) ([]Result, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, fmt.Errorf("writepath: list %s: %w", dir, err)
	}
	results := make([]Result, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("writepath: read %s: %w", path, err)
		}
		var r Result
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("writepath: parse %s: %w", path, err)
		}
		if r.Config == "" {
			return nil, fmt.Errorf("writepath: %s: no \"config\" arm label", path)
		}
		results = append(results, r)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("writepath: no result JSONs in %s", dir)
	}
	return results, nil
}

// Delta is one arm-versus-arm comparison at one concurrency level. The
// percentages are relative to the baseline arm, so a negative value means the
// arm under test is faster.
type Delta struct {
	Name        string
	Arm         string
	Baseline    string
	Concurrency int
	P50Delta    time.Duration
	P95Delta    time.Duration
	P99Delta    time.Duration
	P50Pct      float64
	P95Pct      float64
	P99Pct      float64
	// ThroughputPct is the arm's sustained throughput relative to the
	// baseline's; positive means the arm sustains more ops/s.
	ThroughputPct float64
}

// deltaSpec names one comparison between two arms.
type deltaSpec struct {
	Name     string
	Arm      string
	Baseline string
	Meaning  string
}

// DeltaSpecs are the comparisons the benchmark run requires, in reporting
// order. The arm labels are the ones the harness records in WRITEPATH_CONFIG.
//
// C2a-C1 and C2b-C1 are both here on purpose. C2a-C1 isolates the mechanism
// the evaluation is about — publishing out of band rather than inside the
// request — while C2b-C1 adds the pre-image feature on top of it. They were
// one comparison until the repeated run showed pre-images cost throughput at
// every concurrency level, at which point the combined delta started changing
// sign between levels and stopped being quotable on its own.
var DeltaSpecs = []deltaSpec{
	{"C1-C0", "mongo-c1", "mongo-c0", "cost of the legacy in-band eventing approach"},
	{"C2a-C0", "mongo-c2a", "mongo-c0", "cost of merely having a change-stream reader attached"},
	{"C2b-C0", "mongo-c2b", "mongo-c0", "cost of capture as deployed, i.e. change-stream reader plus pre-images (the paper's capture column)"},
	{"C2b-C2a", "mongo-c2b", "mongo-c2a", "price of element granularity, i.e. pre-image amplification"},
	{"C2a-C1", "mongo-c2a", "mongo-c1", "out-of-band vs. in-band publishing, isolated from the pre-image feature"},
	{"C2b-C1", "mongo-c2b", "mongo-c1", "the same comparison with element granularity switched on — carries both effects at once"},
}

// findDeltaSpec returns the spec named name. Callers address specs by name
// rather than by position, so the slice can gain a comparison without
// silently repointing every existing reference to a different one.
func findDeltaSpec(specs []deltaSpec, name string) (deltaSpec, bool) {
	for _, s := range specs {
		if s.Name == name {
			return s, true
		}
	}
	return deltaSpec{}, false
}

// PostgresDeltaSpecs is the PostgreSQL counterpart. Its C1 is BaSyx Go's own
// transactional outbox with a Kafka sink (postgres-c1). The names differ from
// the MongoDB specs because a name must identify one comparison
// (mustDeltaSpec): "Outbox" is postgres-c1. There is no C2a/C2b split, because
// pre-images are a MongoDB mechanism. C3 (postgres-c3) runs the outbox and the
// adapter together on one stack (#302).
var PostgresDeltaSpecs = []deltaSpec{
	{"Outbox-C0", "postgres-c1", "postgres-c0", "cost of BaSyx Go's own transactional outbox as the writer sees it: the insert inside every write plus its delivery workers' claim, Kafka publish and DELETE on the same database (its events carry no value, except for PCN records)"},
	{"C2-C0", "postgres-c2", "postgres-c0", "cost of logical decoding plus the adapter"},
	{"C2-Outbox", "postgres-c2", "postgres-c1", "adapter capture vs. BaSyx Go's outbox, as paid by the writer"},
	{"C3-C2", "postgres-c3", "postgres-c2", "cost of BaSyx Go's outbox on top of the adapter, both on one stack"},
	{"C3-C0", "postgres-c3", "postgres-c0", "cost of the outbox and the adapter together"},
}

// ComputeDeltas evaluates spec against results, one Delta per concurrency
// level present in both arms. A spec whose arms are not both present yields
// no deltas rather than an error — a partial sweep should still report what
// it has.
//
// The results are aggregated by arm label first, so every delta is a
// difference of per-cell medians over the repeats of each arm. With one result
// file per arm the median is that file's value and this reduces to the
// single-run behaviour.
func ComputeDeltas(results []Result, spec deltaSpec) []Delta {
	return computeDeltas(Aggregate(results), spec)
}

func computeDeltas(aggs []ArmAggregate, spec deltaSpec) []Delta {
	arm := findAggregate(aggs, spec.Arm)
	base := findAggregate(aggs, spec.Baseline)
	if arm == nil || base == nil {
		return nil
	}
	var deltas []Delta
	for _, ac := range arm.Cells {
		bc := findAggregateCell(base.Cells, ac.Concurrency)
		if bc == nil {
			continue
		}
		deltas = append(deltas, Delta{
			Name:          spec.Name,
			Arm:           spec.Arm,
			Baseline:      spec.Baseline,
			Concurrency:   ac.Concurrency,
			P50Delta:      ac.P50.Median - bc.P50.Median,
			P95Delta:      ac.P95.Median - bc.P95.Median,
			P99Delta:      ac.P99.Median - bc.P99.Median,
			P50Pct:        pctChange(bc.P50.Median, ac.P50.Median),
			P95Pct:        pctChange(bc.P95.Median, ac.P95.Median),
			P99Pct:        pctChange(bc.P99.Median, ac.P99.Median),
			ThroughputPct: pctChangeF(bc.Throughput.Median, ac.Throughput.Median),
		})
	}
	slices.SortFunc(deltas, func(a, b Delta) int { return a.Concurrency - b.Concurrency })
	return deltas
}

func pctChange(base, arm time.Duration) float64 {
	return pctChangeF(float64(base), float64(arm))
}

// pctChangeF returns the change from base to arm in percent, or 0 when the
// baseline is zero (no meaningful relative change exists).
func pctChangeF(base, arm float64) float64 {
	if base == 0 {
		return 0
	}
	return (arm - base) / base * 100
}

// RunConstants are the reproducibility facts the write-path evaluation requires alongside the
// numbers. They are not derivable from the result JSONs, so the caller
// supplies them and the report carries them.
type RunConstants struct {
	Dataset         string
	HostCPUs        string
	ContainerLimits string
	BasyxJava       string
	BasyxGo         string
	PreImageTTL     string
	AdapterCommit   string
	Notes           string
}

// RenderReport renders the full Markdown report: one sweep table per backend,
// then the delta tables, then the run constants.
func RenderReport(results []Result, constants RunConstants) string {
	var sb strings.Builder

	sb.WriteString("# Write-path benchmark results\n\n")
	sb.WriteString("Client-observed AAS REST write latency across the configurations of ")
	sb.WriteString("the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms ")
	sb.WriteString("of `evaluation/compose/`. This measures the **client's** write latency, ")
	sb.WriteString("not event-pipeline latency.\n\n")

	sb.WriteString(renderConstants(constants))

	aggs := Aggregate(results)
	for _, backend := range []struct {
		name  string
		match string
		specs []deltaSpec
	}{
		{"MongoDB / BaSyx Java", "mongo", DeltaSpecs},
		{"PostgreSQL / BaSyx Go", "postgres", PostgresDeltaSpecs},
	} {
		subset := filterByPrefix(aggs, backend.match)
		if len(subset) == 0 {
			continue
		}
		fmt.Fprintf(&sb, "## %s\n\n", backend.name)
		sb.WriteString(renderSweepTable(subset))
		sb.WriteString(renderAmplificationTable(subset))
		sb.WriteString(renderDeltas(subset, backend.specs))
	}
	return sb.String()
}

// armLabel matches the canonical arm labels only, so a smoke or probe run
// (mongo-c0-smoke, mongo-c2b-probe3) that ends up in the curated directory by
// accident is left out of the report entirely rather than appearing as an
// extra row in the latency table beside the real arms.
var canonicalArmLabel = regexp.MustCompile(`^(mongo|postgres)-c[0-9]+[ab]?$`)

func filterByPrefix(aggs []ArmAggregate, prefix string) []ArmAggregate {
	var out []ArmAggregate
	for _, a := range aggs {
		if strings.HasPrefix(a.Config, prefix) && canonicalArmLabel.MatchString(a.Config) {
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Config < out[j].Config })
	return out
}

// renderSweepTable renders configuration x N -> p50/p95/p99, throughput,
// errors — the primary table the benchmark run asks for. Each cell shows the
// median over the arm's k repeats followed by the min–max range; k = 1 cells
// show the bare value, because a zero-width range would suggest a dispersion
// that was never measured.
func renderSweepTable(aggs []ArmAggregate) string {
	var sb strings.Builder
	sb.WriteString("### Latency and throughput\n\n")
	sb.WriteString(repeatNote(aggs))
	sb.WriteString("| Config | N | k | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |\n")
	sb.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, a := range aggs {
		for _, c := range a.Cells {
			fmt.Fprintf(&sb, "| %s | %d | %d | %s | %s | %s | %s | %d |\n",
				a.Config, c.Concurrency, c.Repeats,
				formatDurationSpread(c.P50, c.Repeats), formatDurationSpread(c.P95, c.Repeats),
				formatDurationSpread(c.P99, c.Repeats),
				formatFloatSpread(c.Throughput, c.Repeats), c.Errors)
		}
	}
	sb.WriteString("\n")
	return sb.String()
}

// repeatNote states the repeat count in prose above the table, so a reader does
// not have to infer the protocol from the k column. The range is taken over the
// per-cell counts the k column actually prints, not over the per-arm file
// counts, so the prose cannot claim a k the rows contradict.
func repeatNote(aggs []ArmAggregate) string {
	lo, hi := 0, 0
	for _, a := range aggs {
		for _, c := range a.Cells {
			if lo == 0 || c.Repeats < lo {
				lo = c.Repeats
			}
			if c.Repeats > hi {
				hi = c.Repeats
			}
		}
	}
	switch {
	case hi <= 1:
		return "Each arm was measured once (k = 1), so these cells carry no dispersion: " +
			"single-run tails are not separable from run-to-run noise.\n\n"
	case lo == hi:
		return fmt.Sprintf("Cells are the **median of %d repeats** of the same arm, with the "+
			"min–max range in brackets (k = %d). Each arm's repeats run back to back on the "+
			"same warm process, after the discarded warm-up sweep, so the spread is "+
			"run-to-run variance and not warm-up.\n\n", hi, hi)
	default:
		return fmt.Sprintf("Cells are the **median of the repeats** of the same arm, with the "+
			"min–max range in brackets. The repeat count varies by arm (k = %d–%d) and is "+
			"given per row; a k of 1 means the cell is a single measurement with no "+
			"dispersion behind it.\n\n", lo, hi)
	}
}

// formatDurationSpread and formatFloatSpread branch on the repeat count, not on
// Min == Max. Equal bounds over several repeats are a signal in their own right
// — most often the same result file counted twice — and printing those as a
// bare number would read as "one measurement" instead of "these agreed".
func formatDurationSpread(s DurationSpread, repeats int) string {
	if repeats <= 1 {
		return fmt.Sprintf("%.2f", millis(s.Median))
	}
	return fmt.Sprintf("%.2f [%.2f–%.2f]", millis(s.Median), millis(s.Min), millis(s.Max))
}

func formatFloatSpread(s FloatSpread, repeats int) string {
	if repeats <= 1 {
		return fmt.Sprintf("%.1f", s.Median)
	}
	return fmt.Sprintf("%.1f [%.1f–%.1f]", s.Median, s.Min, s.Max)
}

// renderAmplificationTable renders the DB-side counters. Arms without an
// amplification block are listed as "not collected" rather than omitted, so a
// missing probe is visible instead of looking like a zero.
func renderAmplificationTable(aggs []ArmAggregate) string {
	var sb strings.Builder
	sb.WriteString("### DB-side amplification\n\n")
	sb.WriteString("These counters are a whole-run delta carried over from **one repeat per arm**, " +
		"not aggregated across repeats: summing deltas from separate sweeps would state a total " +
		"no single run measured. Unlike the latency cells above they therefore carry no " +
		"dispersion, and which repeat they come from is unspecified.\n\n")
	sb.WriteString("| Config | Write ops | Counter | Value |\n|---|---:|---|---:|\n")
	for _, r := range aggs {
		if len(r.Amplification) == 0 {
			fmt.Fprintf(&sb, "| %s | — | not collected | — |\n", r.Config)
			continue
		}
		writeOps := intFrom(r.Amplification["write_ops"])
		if m, ok := r.Amplification["mongo"].(map[string]any); ok {
			fmt.Fprintf(&sb, "| %s | %d | pre-image inserts | %d |\n", r.Config, writeOps, intFrom(m["preimage_count_delta"]))
			fmt.Fprintf(&sb, "| %s | %d | pre-image bytes | %d |\n", r.Config, writeOps, intFrom(m["size_bytes_delta"]))
			fmt.Fprintf(&sb, "| %s | %d | bytes per write | %.1f |\n", r.Config, writeOps, floatFrom(m["bytes_per_write"]))
			fmt.Fprintf(&sb, "| %s | %d | size measurable | %v |\n", r.Config, writeOps, m["size_known"])
			continue
		}
		if m, ok := r.Amplification["postgres"].(map[string]any); ok {
			fmt.Fprintf(&sb, "| %s | %d | WAL bytes | %d |\n", r.Config, writeOps, intFrom(m["wal_bytes_delta"]))
			fmt.Fprintf(&sb, "| %s | %d | WAL bytes per write | %.1f |\n", r.Config, writeOps, floatFrom(m["wal_bytes_per_write"]))
			fmt.Fprintf(&sb, "| %s | %d | slot present | %v |\n", r.Config, writeOps, m["slot_present"])
			fmt.Fprintf(&sb, "| %s | %d | slot lag bytes (after) | %d |\n", r.Config, writeOps, intFrom(m["slot_lag_bytes_after"]))
			continue
		}
		fmt.Fprintf(&sb, "| %s | %d | no backend block | — |\n", r.Config, writeOps)
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderDeltas(aggs []ArmAggregate, specs []deltaSpec) string {
	var sb strings.Builder
	sb.WriteString("### Deltas\n\n")
	sb.WriteString("Every delta is a difference of the **per-cell medians** above, not of single " +
		"runs. Read it against the min–max ranges in the latency table: a delta smaller than " +
		"the overlap of the two arms' ranges is not an effect.\n\n")
	any := false
	for _, spec := range specs {
		deltas := computeDeltas(aggs, spec)
		if len(deltas) == 0 {
			fmt.Fprintf(&sb, "**%s** (%s) — not computable: %s or %s missing from this run.\n\n",
				spec.Name, spec.Meaning, spec.Arm, spec.Baseline)
			continue
		}
		any = true
		fmt.Fprintf(&sb, "**%s** — %s (`%s` minus `%s`; negative means faster)\n\n",
			spec.Name, spec.Meaning, spec.Arm, spec.Baseline)
		sb.WriteString("| N | Δp50 (ms) | Δp50 (%) | Δp95 (ms) | Δp95 (%) | Δp99 (ms) | Δp99 (%) | ΔThroughput (%) |\n")
		sb.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, d := range deltas {
			fmt.Fprintf(&sb, "| %d | %+.2f | %+.1f | %+.2f | %+.1f | %+.2f | %+.1f | %+.1f |\n",
				d.Concurrency, millis(d.P50Delta), d.P50Pct, millis(d.P95Delta), d.P95Pct,
				millis(d.P99Delta), d.P99Pct, d.ThroughputPct)
		}
		sb.WriteString("\n")
	}
	if !any {
		sb.WriteString("_No delta was computable from this run._\n\n")
	}
	return sb.String()
}

func renderConstants(c RunConstants) string {
	var sb strings.Builder
	sb.WriteString("## Run constants\n\n")
	sb.WriteString("Without these the numbers are not reproducible and the CPU-contention ")
	sb.WriteString("threat cannot be assessed by a reader (its acceptance criteria).\n\n")
	sb.WriteString("| Constant | Value |\n|---|---|\n")
	for _, row := range [][2]string{
		{"Dataset", c.Dataset},
		{"Host CPU headroom", c.HostCPUs},
		{"Container limits", c.ContainerLimits},
		{"BaSyx Java (C1)", c.BasyxJava},
		{"BaSyx Go", c.BasyxGo},
		{"Pre-image retention", c.PreImageTTL},
		{"Adapter image commit", c.AdapterCommit},
	} {
		value := row[1]
		if value == "" {
			value = "_not recorded_"
		}
		fmt.Fprintf(&sb, "| %s | %s |\n", row[0], value)
	}
	sb.WriteString("\n")
	if c.Notes != "" {
		sb.WriteString(c.Notes)
		sb.WriteString("\n\n")
	}
	return sb.String()
}

func millis(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// intFrom and floatFrom read numbers out of the amplification map, which is
// map[string]any decoded from JSON — so every number arrives as float64.
func intFrom(v any) int64 {
	f, _ := v.(float64)
	return int64(f)
}

func floatFrom(v any) float64 {
	f, _ := v.(float64)
	return f
}
