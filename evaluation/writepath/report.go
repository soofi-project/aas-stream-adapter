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

// deltaSpec names one of the four comparisons the benchmark run asks for.
type deltaSpec struct {
	Name     string
	Arm      string
	Baseline string
	Meaning  string
}

// DeltaSpecs are the four comparisons the benchmark run requires, in reporting order. The
// arm labels are the ones the harness records in WRITEPATH_CONFIG.
var DeltaSpecs = []deltaSpec{
	{"C1-C0", "mongo-c1", "mongo-c0", "cost of the legacy in-band eventing approach"},
	{"C2a-C0", "mongo-c2a", "mongo-c0", "cost of merely having a change-stream reader attached"},
	{"C2b-C2a", "mongo-c2b", "mongo-c2a", "price of element granularity, i.e. pre-image amplification"},
	{"C2b-C1", "mongo-c2b", "mongo-c1", "the headline comparison"},
}

// PostgresDeltaSpecs is the PostgreSQL counterpart. There is no C1 — BaSyx Go
// ships no event mechanism to compare against, which is itself a finding — and
// no C2a/C2b split, because pre-images are a MongoDB mechanism.
var PostgresDeltaSpecs = []deltaSpec{
	{"C2-C0", "postgres-c2", "postgres-c0", "cost of logical decoding plus the adapter"},
}

// ComputeDeltas evaluates spec against results, one Delta per concurrency
// level present in both arms. A spec whose arms are not both present yields
// no deltas rather than an error — a partial sweep should still report what
// it has.
func ComputeDeltas(results []Result, spec deltaSpec) []Delta {
	arm := findResult(results, spec.Arm)
	base := findResult(results, spec.Baseline)
	if arm == nil || base == nil {
		return nil
	}
	var deltas []Delta
	for _, ac := range arm.Cells {
		bc := findCell(base.Cells, ac.Concurrency)
		if bc == nil {
			continue
		}
		deltas = append(deltas, Delta{
			Name:          spec.Name,
			Arm:           spec.Arm,
			Baseline:      spec.Baseline,
			Concurrency:   ac.Concurrency,
			P50Delta:      ac.P50 - bc.P50,
			P95Delta:      ac.P95 - bc.P95,
			P99Delta:      ac.P99 - bc.P99,
			P50Pct:        pctChange(bc.P50, ac.P50),
			P95Pct:        pctChange(bc.P95, ac.P95),
			P99Pct:        pctChange(bc.P99, ac.P99),
			ThroughputPct: pctChangeF(bc.Throughput, ac.Throughput),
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

// findResult returns the result for armLabel, or nil. Exact match on the
// recorded label — a smoke run labelled "mongo-c0-smoke" is deliberately not
// treated as "mongo-c0".
func findResult(results []Result, armLabel string) *Result {
	for i := range results {
		if results[i].Config == armLabel {
			return &results[i]
		}
	}
	return nil
}

func findCell(cells []CellResult, concurrency int) *CellResult {
	for i := range cells {
		if cells[i].Concurrency == concurrency {
			return &cells[i]
		}
	}
	return nil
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
	sb.WriteString("Client-observed AAS REST write latency across the six configurations of ")
	sb.WriteString("the write-path evaluation. Measured with `evaluation/writepath/` against the compose arms ")
	sb.WriteString("of `evaluation/compose/`. This measures the **client's** write latency, ")
	sb.WriteString("not event-pipeline latency.\n\n")

	sb.WriteString(renderConstants(constants))

	for _, backend := range []struct {
		name  string
		match string
		specs []deltaSpec
	}{
		{"MongoDB / BaSyx Java", "mongo", DeltaSpecs},
		{"PostgreSQL / BaSyx Go", "postgres", PostgresDeltaSpecs},
	} {
		subset := filterByPrefix(results, backend.match)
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

func filterByPrefix(results []Result, prefix string) []Result {
	var out []Result
	for _, r := range results {
		if strings.HasPrefix(r.Config, prefix) && canonicalArmLabel.MatchString(r.Config) {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Config < out[j].Config })
	return out
}

// renderSweepTable renders configuration x N -> p50/p95/p99, throughput,
// errors — the primary table the benchmark run asks for.
func renderSweepTable(results []Result) string {
	var sb strings.Builder
	sb.WriteString("### Latency and throughput\n\n")
	sb.WriteString("| Config | N | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (ops/s) | Errors |\n")
	sb.WriteString("|---|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range results {
		cells := slices.Clone(r.Cells)
		slices.SortFunc(cells, func(a, b CellResult) int { return a.Concurrency - b.Concurrency })
		for _, c := range cells {
			fmt.Fprintf(&sb, "| %s | %d | %.2f | %.2f | %.2f | %.1f | %d |\n",
				r.Config, c.Concurrency, millis(c.P50), millis(c.P95), millis(c.P99), c.Throughput, c.Errors)
		}
	}
	sb.WriteString("\n")
	return sb.String()
}

// renderAmplificationTable renders the DB-side counters. Arms without an
// amplification block are listed as "not collected" rather than omitted, so a
// missing probe is visible instead of looking like a zero.
func renderAmplificationTable(results []Result) string {
	var sb strings.Builder
	sb.WriteString("### DB-side amplification\n\n")
	sb.WriteString("| Config | Write ops | Counter | Value |\n|---|---:|---|---:|\n")
	for _, r := range results {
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

func renderDeltas(results []Result, specs []deltaSpec) string {
	var sb strings.Builder
	sb.WriteString("### Deltas\n\n")
	any := false
	for _, spec := range specs {
		deltas := ComputeDeltas(results, spec)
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
