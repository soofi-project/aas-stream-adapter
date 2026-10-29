package matrix

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// LoadObservedCacheLatencyResults reads every curated result JSON in dir,
// mirroring ordering.LoadResults' shape (glob, parse, reject a missing
// "config" label) for the observed-cache-latency result type.
func LoadObservedCacheLatencyResults(dir string) ([]ObservedCacheLatencyResult, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, fmt.Errorf("matrix: list %s: %w", dir, err)
	}
	results := make([]ObservedCacheLatencyResult, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("matrix: read %s: %w", path, err)
		}
		var r ObservedCacheLatencyResult
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("matrix: parse %s: %w", path, err)
		}
		if r.Config == "" {
			return nil, fmt.Errorf("matrix: %s: no \"config\" run label", path)
		}
		results = append(results, r)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("matrix: no result JSONs in %s", dir)
	}
	return results, nil
}

// FloatSpread is the float64 counterpart of a median-with-range summary over
// a set of repeats — the observed-cache-latency figures are already in
// microseconds as float64, so time.Duration-based Spread (evaluation/ordering)
// does not fit and is not worth converting through. A small local
// reimplementation, same call made already for percentilesUs vs.
// writepath.Percentiles.
type FloatSpread struct {
	Median float64
	Min    float64
	Max    float64
}

// floatSpread folds a set of per-repeat values into a median and a range.
func floatSpread(values []float64) FloatSpread {
	if len(values) == 0 {
		return FloatSpread{}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	mid := len(sorted) / 2
	median := sorted[mid]
	if len(sorted)%2 == 0 {
		median = (sorted[mid-1] + sorted[mid]) / 2
	}
	return FloatSpread{Median: median, Min: sorted[0], Max: sorted[len(sorted)-1]}
}

// ArmLatencyAggregate is one (backend, cache state, arm) triple folded across
// every repeat that measured it.
type ArmLatencyAggregate struct {
	Backend    string
	CacheState string
	Arm        string
	// Repeats is how many result files contributed a measurement of this arm.
	Repeats int
	// N is summed across repeats: it counts samples, and a median would hide a
	// repeat in which the arm collected fewer ops than the rest.
	N             int
	P50, P95, P99 FloatSpread
	Mean          FloatSpread
}

// DeltaAggregate is one (backend, cache state) pair's paired-delta mean,
// folded across every repeat that measured it.
type DeltaAggregate struct {
	Backend, CacheState string
	Repeats             int
	N                   int
	MeanDeltaUs         FloatSpread
}

type armKey struct{ backend, cacheState, arm string }
type deltaKey struct{ backend, cacheState string }

// AggregateObservedCacheLatencyArms groups every arm across all curated
// results by (backend, cache state, arm) and folds each group's per-repeat
// percentiles into a median with a min-max range, in first-seen order.
func AggregateObservedCacheLatencyArms(results []ObservedCacheLatencyResult) []ArmLatencyAggregate {
	var order []armKey
	p50s := map[armKey][]float64{}
	p95s := map[armKey][]float64{}
	p99s := map[armKey][]float64{}
	means := map[armKey][]float64{}
	ns := map[armKey]int{}
	repeats := map[armKey]int{}

	for _, r := range results {
		for _, a := range r.Arms {
			k := armKey{a.Backend, a.CacheState, a.Arm}
			if _, seen := repeats[k]; !seen {
				order = append(order, k)
			}
			repeats[k]++
			ns[k] += a.N
			p50s[k] = append(p50s[k], a.P50Us)
			p95s[k] = append(p95s[k], a.P95Us)
			p99s[k] = append(p99s[k], a.P99Us)
			means[k] = append(means[k], a.MeanUs)
		}
	}

	slices.SortFunc(order, func(a, b armKey) int {
		if c := strings.Compare(a.backend, b.backend); c != 0 {
			return c
		}
		if c := strings.Compare(a.cacheState, b.cacheState); c != 0 {
			return c
		}
		return strings.Compare(a.arm, b.arm)
	})

	out := make([]ArmLatencyAggregate, 0, len(order))
	for _, k := range order {
		out = append(out, ArmLatencyAggregate{
			Backend:    k.backend,
			CacheState: k.cacheState,
			Arm:        k.arm,
			Repeats:    repeats[k],
			N:          ns[k],
			P50:        floatSpread(p50s[k]),
			P95:        floatSpread(p95s[k]),
			P99:        floatSpread(p99s[k]),
			Mean:       floatSpread(means[k]),
		})
	}
	return out
}

// AggregateObservedCacheLatencyDeltas groups every result's paired delta by
// (backend, cache state) and folds each result's own mean delta (via
// summarizePairedDelta, one value per result) into a median with a min-max
// range across repeats, in first-seen order.
func AggregateObservedCacheLatencyDeltas(results []ObservedCacheLatencyResult) []DeltaAggregate {
	var order []deltaKey
	means := map[deltaKey][]float64{}
	ns := map[deltaKey]int{}
	repeats := map[deltaKey]int{}

	for _, r := range results {
		for _, s := range summarizePairedDelta(r.PairedDelta) {
			k := deltaKey{s.backend, s.cacheState}
			if _, seen := repeats[k]; !seen {
				order = append(order, k)
			}
			repeats[k]++
			ns[k] += s.n
			means[k] = append(means[k], s.meanDeltaUs)
		}
	}

	slices.SortFunc(order, func(a, b deltaKey) int {
		if c := strings.Compare(a.backend, b.backend); c != 0 {
			return c
		}
		return strings.Compare(a.cacheState, b.cacheState)
	})

	out := make([]DeltaAggregate, 0, len(order))
	for _, k := range order {
		out = append(out, DeltaAggregate{
			Backend:     k.backend,
			CacheState:  k.cacheState,
			Repeats:     repeats[k],
			N:           ns[k],
			MeanDeltaUs: floatSpread(means[k]),
		})
	}
	return out
}

// ObservedCacheLatencyReportConstants are the run parameters the curated
// result JSONs do not carry but that no figure below is interpretable
// without — mirrors ordering.LatencyConstants' role for this report.
type ObservedCacheLatencyReportConstants struct {
	// Dataset describes the seeded submodel/property the harness writes to,
	// e.g. "single seeded submodel, Prop1 (xs:string), BEE_EXACT (relExact) +
	// BEE_ANCESTOR (whole-submodel, relChangeBelow)".
	Dataset string
	// AdapterCommit pins the bridge build the numbers were produced with.
	AdapterCommit string
	// Notes is free text appended verbatim.
	Notes string
}

// RenderObservedCacheLatencyAggregateReport renders the curated,
// multi-repeat observed-cache-latency report: a run-constants table, then one
// section per backend with an arms table (median with min-max range across
// repeats) and a paired-delta table.
func RenderObservedCacheLatencyAggregateReport(results []ObservedCacheLatencyResult, c ObservedCacheLatencyReportConstants) string {
	var b strings.Builder
	b.WriteString("# Observed-state cache latency\n\n")
	b.WriteString("**Generated — do not hand-edit.** Rendered by ")
	b.WriteString("`matrix.RenderObservedCacheLatencyAggregateReport` via ")
	b.WriteString("`TestRenderObservedCacheLatencyReport_Aggregated`.\n\n")

	arms := AggregateObservedCacheLatencyArms(results)
	deltas := AggregateObservedCacheLatencyDeltas(results)

	repeats := 0
	// Ops and warmup are run parameters that differ per backend, so they are
	// collected per backend and rendered as a list ("mongo 200, postgres 100").
	opsByBackend := map[string]string{}
	warmupByBackend := map[string]string{}
	{
		ops := map[string]map[int]bool{}
		warm := map[string]map[int]bool{}
		for _, r := range results {
			be, _, _ := strings.Cut(r.Config, "_")
			if ops[be] == nil {
				ops[be], warm[be] = map[int]bool{}, map[int]bool{}
			}
			ops[be][r.Ops] = true
			warm[be][r.WarmupOps] = true
		}
		join := func(m map[int]bool) string {
			vals := make([]int, 0, len(m))
			for v := range m {
				vals = append(vals, v)
			}
			slices.Sort(vals)
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprintf("%d", v)
			}
			return strings.Join(parts, "/")
		}
		for be := range ops {
			opsByBackend[be], warmupByBackend[be] = join(ops[be]), join(warm[be])
		}
	}
	perBackend := func(m map[string]string) string {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = k + " " + m[k]
		}
		return strings.Join(parts, ", ")
	}
	for _, a := range arms {
		if a.Repeats > repeats {
			repeats = a.Repeats
		}
	}

	b.WriteString("## Run constants\n\n")
	b.WriteString("| Constant | Value |\n|---|---|\n")
	for _, row := range [][2]string{
		{"Ops per arm", perBackend(opsByBackend)},
		{"Warmup ops (discarded)", perBackend(warmupByBackend)},
		{"Repeats", fmt.Sprintf("%d", repeats)},
		{"Dataset", orNotRecorded(c.Dataset)},
		{"Adapter/bridge commit", orNotRecorded(c.AdapterCommit)},
	} {
		fmt.Fprintf(&b, "| %s | %s |\n", row[0], row[1])
	}
	b.WriteString("\n")

	backends := []string{}
	seenBackend := map[string]bool{}
	for _, a := range arms {
		if !seenBackend[a.Backend] {
			seenBackend[a.Backend] = true
			backends = append(backends, a.Backend)
		}
	}
	slices.Sort(backends)

	for _, backend := range backends {
		fmt.Fprintf(&b, "## %s\n\n", backend)

		b.WriteString("| Backend | Cache | Arm | N | p50 (us) | p95 (us) | p99 (us) | mean (us) |\n")
		b.WriteString("|---|---|---|---:|---:|---:|---:|---:|\n")
		for _, a := range arms {
			if a.Backend != backend {
				continue
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %d | %s | %s | %s | %s |\n",
				a.Backend, a.CacheState, a.Arm, a.N,
				renderFloatSpread(a.P50), renderFloatSpread(a.P95),
				renderFloatSpread(a.P99), renderFloatSpread(a.Mean))
		}
		b.WriteString("\n")

		b.WriteString("### Paired delta (ancestor − exact, same write)\n\n")
		hasDelta := false
		for _, d := range deltas {
			if d.Backend == backend {
				hasDelta = true
				break
			}
		}
		if !hasDelta {
			b.WriteString("(no paired samples)\n\n")
			continue
		}
		b.WriteString("| Backend | Cache | N | mean delta (us) |\n")
		b.WriteString("|---|---|---:|---:|\n")
		for _, d := range deltas {
			if d.Backend != backend {
				continue
			}
			fmt.Fprintf(&b, "| %s | %s | %d | %s |\n",
				d.Backend, d.CacheState, d.N, renderFloatSpread(d.MeanDeltaUs))
		}
		b.WriteString("\n")
	}

	if c.Notes != "" {
		b.WriteString("## Notes\n\n")
		b.WriteString(c.Notes)
		b.WriteString("\n")
	}
	return b.String()
}

func orNotRecorded(s string) string {
	if s == "" {
		return "_not recorded_"
	}
	return s
}

// renderFloatSpread prints the median, with the range only when there is more
// than one repeat — a zero-width range printed beside a single measurement
// would suggest a dispersion nobody measured.
func renderFloatSpread(s FloatSpread) string {
	if s.Min == s.Max {
		return fmt.Sprintf("%.1f", s.Median)
	}
	return fmt.Sprintf("%.1f (%.1f–%.1f)", s.Median, s.Min, s.Max)
}
