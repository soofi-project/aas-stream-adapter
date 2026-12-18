// Aggregation of several benchmark runs into one reportable set of cells.
//
// Mirrors evaluation/writepath/aggregate.go: median as the central value,
// min–max as the run-to-run dispersion, a per-cell Repeats count so the report
// can never claim a k its rows do not support, and NaN values dropped rather
// than allowed to erase a cell.
//
// Two things are specific to this benchmark.
//
// Sizes are deterministic to the byte, so they are not a distribution at all.
// Repeats that disagree mean the fixtures or the encoders changed between runs
// and the directory mixes incompatible results — that is an error, not
// something to take a median of.
//
// Ratios are computed per run and then reduced, never as the ratio of two
// medians. Machine load in a run is common to both modes, so it cancels inside
// the per-run ratio; dividing two independently noisy medians throws that
// cancellation away. It is what makes the encode/decode comparison quotable:
// the absolute ns/op figures carry the load and can scatter between runs, while
// the per-run decode ratio holds near-constant across every fixture and run.

package benchmark

import (
	"fmt"
	"math"
	"slices"
	"sort"
)

// FloatSpread is one statistic of one cell over the repeats behind it.
// Median is the reported value; Min and Max bound the run-to-run dispersion.
//
// Count is how many repeats actually fed the median, which is not always the
// cell's repeat count: NaN and infinite values are dropped (see floatSpread),
// and a ratio against a zero baseline yields none at all. The renderer branches
// on Count rather than on the cell's k, so a statistic reduced from fewer
// repeats than its row claims cannot be printed as if it were not, and a
// statistic with no values behind it prints as "no data" instead of 0.
type FloatSpread struct {
	Median float64
	Min    float64
	Max    float64
	Count  int
}

// SizeAggregate is one (fixture, mode) wire size. Bytes is exact, not a
// median: every repeat agreed on it or Aggregate failed.
type SizeAggregate struct {
	Fixture     string
	Size        string
	Mode        string
	Repeats     int
	Bytes       int
	OverheadPct float64
}

// ThroughputAggregate is one (fixture, mode, stage) encode or decode cell.
type ThroughputAggregate struct {
	Fixture     string
	Size        string
	Mode        string
	Stage       string
	Repeats     int
	NsPerOp     FloatSpread
	MBs         FloatSpread
	AllocsPerOp FloatSpread
}

// LatencyAggregate is one (fixture, mode) publish-latency cell. Ops is the
// per-repeat measured op count; it is the median only in the degenerate case
// where repeats were run with different BENCH_OPS.
type LatencyAggregate struct {
	Fixture string
	Size    string
	Mode    string
	Repeats int
	Ops     int
	P50Us   FloatSpread
	P95Us   FloatSpread
	P99Us   FloatSpread
	MeanUs  FloatSpread
}

// RatioAggregate is json+blob relative to json for one fixture, reduced from
// the per-run ratios. Repeats is how many runs contributed a ratio — a run
// missing either mode contributes none.
type RatioAggregate struct {
	Fixture string
	Size    string
	// Stage is "encode"/"decode" for throughput ratios and the latency
	// statistic ("p50", "p95", "mean") for latency ratios.
	Stage   string
	Repeats int
	Ratio   FloatSpread
}

// Aggregates is everything a curated results directory yields.
type Aggregates struct {
	Sizes            []SizeAggregate
	Throughputs      []ThroughputAggregate
	ThroughputRatios []RatioAggregate
	Latencies        []LatencyAggregate
	LatencyRatios    []RatioAggregate
	// SizeRuns, ThroughputRuns and LatencyRuns are how many of the loaded
	// result files carried each table. They differ because size+throughput and
	// size+latency come from two different entry points.
	SizeRuns       int
	ThroughputRuns int
	LatencyRuns    int
}

// Aggregate folds results into one set of cells. It returns an error only for
// a divergence that makes the set incoherent — currently a size that differs
// between repeats of the same (fixture, mode).
func Aggregate(results []Result) (Aggregates, error) {
	var aggs Aggregates

	sizes, err := aggregateSizes(results)
	if err != nil {
		return Aggregates{}, err
	}
	aggs.Sizes = sizes
	aggs.Throughputs = aggregateThroughputs(results)
	aggs.ThroughputRatios = throughputRatios(results)
	aggs.Latencies = aggregateLatencies(results)
	aggs.LatencyRatios = latencyRatios(results)

	for _, r := range results {
		if len(r.Sizes) > 0 {
			aggs.SizeRuns++
		}
		if len(r.Throughputs) > 0 {
			aggs.ThroughputRuns++
		}
		if len(r.Latencies) > 0 {
			aggs.LatencyRuns++
		}
	}
	return aggs, nil
}

// cellKey identifies a cell across repeats.
type cellKey struct {
	fixture string
	mode    string
	stage   string
}

func aggregateSizes(results []Result) ([]SizeAggregate, error) {
	order := []cellKey{}
	byCell := map[cellKey][]SizePoint{}
	for _, r := range results {
		for _, p := range r.Sizes {
			k := cellKey{fixture: p.Fixture, mode: p.Mode}
			if _, seen := byCell[k]; !seen {
				order = append(order, k)
			}
			byCell[k] = append(byCell[k], p)
		}
	}

	out := make([]SizeAggregate, 0, len(order))
	for _, k := range order {
		pts := byCell[k]
		first := pts[0]
		for _, p := range pts[1:] {
			// Sizes are deterministic. A divergence means the results
			// directory mixes runs of different fixtures or encoders, and
			// silently reporting a median of them would publish a byte count
			// no build ever produced.
			if p.Bytes != first.Bytes {
				return nil, fmt.Errorf("benchmark: %s/%s wire size differs between repeats (%d vs %d bytes) — "+
					"sizes are deterministic, so the results directory mixes incompatible runs",
					k.fixture, k.mode, first.Bytes, p.Bytes)
			}
		}
		out = append(out, SizeAggregate{
			Fixture:     first.Fixture,
			Size:        first.Size,
			Mode:        first.Mode,
			Repeats:     len(pts),
			Bytes:       first.Bytes,
			OverheadPct: first.OverheadPct,
		})
	}
	sortCells(out, func(a SizeAggregate) cellKey { return cellKey{a.Fixture, a.Mode, ""} })
	return out, nil
}

func aggregateThroughputs(results []Result) []ThroughputAggregate {
	order := []cellKey{}
	byCell := map[cellKey][]ThroughputPoint{}
	for _, r := range results {
		for _, p := range r.Throughputs {
			k := cellKey{p.Fixture, p.Mode, p.Stage}
			if _, seen := byCell[k]; !seen {
				order = append(order, k)
			}
			byCell[k] = append(byCell[k], p)
		}
	}

	out := make([]ThroughputAggregate, 0, len(order))
	for _, k := range order {
		pts := byCell[k]
		ns := make([]float64, 0, len(pts))
		mbs := make([]float64, 0, len(pts))
		allocs := make([]float64, 0, len(pts))
		for _, p := range pts {
			ns = append(ns, p.NsPerOp)
			mbs = append(mbs, p.MBs)
			allocs = append(allocs, p.AllocsPerOp)
		}
		out = append(out, ThroughputAggregate{
			Fixture:     pts[0].Fixture,
			Size:        pts[0].Size,
			Mode:        pts[0].Mode,
			Stage:       pts[0].Stage,
			Repeats:     len(pts),
			NsPerOp:     floatSpread(ns),
			MBs:         floatSpread(mbs),
			AllocsPerOp: floatSpread(allocs),
		})
	}
	sortCells(out, func(a ThroughputAggregate) cellKey { return cellKey{a.Fixture, a.Mode, a.Stage} })
	return out
}

func aggregateLatencies(results []Result) []LatencyAggregate {
	order := []cellKey{}
	byCell := map[cellKey][]LatencyPoint{}
	for _, r := range results {
		for _, p := range r.Latencies {
			k := cellKey{fixture: p.Fixture, mode: p.Mode}
			if _, seen := byCell[k]; !seen {
				order = append(order, k)
			}
			byCell[k] = append(byCell[k], p)
		}
	}

	out := make([]LatencyAggregate, 0, len(order))
	for _, k := range order {
		pts := byCell[k]
		p50 := make([]float64, 0, len(pts))
		p95 := make([]float64, 0, len(pts))
		p99 := make([]float64, 0, len(pts))
		mean := make([]float64, 0, len(pts))
		ops := make([]float64, 0, len(pts))
		for _, p := range pts {
			p50 = append(p50, p.P50Us)
			p95 = append(p95, p.P95Us)
			p99 = append(p99, p.P99Us)
			mean = append(mean, p.MeanUs)
			ops = append(ops, float64(p.N))
		}
		out = append(out, LatencyAggregate{
			Fixture: pts[0].Fixture,
			Size:    pts[0].Size,
			Mode:    pts[0].Mode,
			Repeats: len(pts),
			Ops:     int(floatSpread(ops).Median),
			P50Us:   floatSpread(p50),
			P95Us:   floatSpread(p95),
			P99Us:   floatSpread(p99),
			MeanUs:  floatSpread(mean),
		})
	}
	sortCells(out, func(a LatencyAggregate) cellKey { return cellKey{a.Fixture, a.Mode, ""} })
	return out
}

// throughputRatios computes, per run and per (fixture, stage), the json+blob
// ns/op over the json ns/op, then reduces the per-run ratios to a spread.
func throughputRatios(results []Result) []RatioAggregate {
	order := []cellKey{}
	byCell := map[cellKey][]float64{}
	for _, r := range results {
		// index this run's points so the two modes can be paired within it
		idx := map[cellKey]float64{}
		for _, p := range r.Throughputs {
			idx[cellKey{p.Fixture, p.Mode, p.Stage}] = p.NsPerOp
		}
		for _, p := range r.Throughputs {
			if p.Mode != string(ModeJSONBlob) {
				continue
			}
			base, ok := idx[cellKey{p.Fixture, string(ModeJSON), p.Stage}]
			if !ok {
				continue
			}
			k := cellKey{fixture: p.Fixture, stage: p.Stage}
			if _, seen := byCell[k]; !seen {
				order = append(order, k)
			}
			byCell[k] = append(byCell[k], ratio(p.NsPerOp, base))
		}
	}
	return buildRatios(order, byCell, sizeOfFixtureFromThroughput(results))
}

// latencyRatios does the same for the publish path, on p50 and on the mean.
// p50 is the headline; the mean is carried because it is the statistic the
// tail moves, and a difference visible in one but not the other is worth
// seeing before it is called a null result.
func latencyRatios(results []Result) []RatioAggregate {
	order := []cellKey{}
	byCell := map[cellKey][]float64{}
	stats := []struct {
		name string
		get  func(LatencyPoint) float64
	}{
		{"p50", func(p LatencyPoint) float64 { return p.P50Us }},
		{"p95", func(p LatencyPoint) float64 { return p.P95Us }},
		{"mean", func(p LatencyPoint) float64 { return p.MeanUs }},
	}
	for _, r := range results {
		idx := map[cellKey]LatencyPoint{}
		for _, p := range r.Latencies {
			idx[cellKey{fixture: p.Fixture, mode: p.Mode}] = p
		}
		for _, p := range r.Latencies {
			if p.Mode != string(ModeJSONBlob) {
				continue
			}
			base, ok := idx[cellKey{fixture: p.Fixture, mode: string(ModeJSON)}]
			if !ok {
				continue
			}
			for _, st := range stats {
				k := cellKey{fixture: p.Fixture, stage: st.name}
				if _, seen := byCell[k]; !seen {
					order = append(order, k)
				}
				byCell[k] = append(byCell[k], ratio(st.get(p), st.get(base)))
			}
		}
	}
	return buildRatios(order, byCell, sizeOfFixtureFromLatency(results))
}

func buildRatios(order []cellKey, byCell map[cellKey][]float64, sizeOf map[string]string) []RatioAggregate {
	out := make([]RatioAggregate, 0, len(order))
	for _, k := range order {
		spread := floatSpread(byCell[k])
		out = append(out, RatioAggregate{
			Fixture: k.fixture,
			Size:    sizeOf[k.fixture],
			Stage:   k.stage,
			Repeats: spread.Count,
			Ratio:   spread,
		})
	}
	sortCells(out, func(a RatioAggregate) cellKey { return cellKey{fixture: a.Fixture, stage: a.Stage} })
	return out
}

func sizeOfFixtureFromThroughput(results []Result) map[string]string {
	m := map[string]string{}
	for _, r := range results {
		for _, p := range r.Throughputs {
			m[p.Fixture] = p.Size
		}
	}
	return m
}

func sizeOfFixtureFromLatency(results []Result) map[string]string {
	m := map[string]string{}
	for _, r := range results {
		for _, p := range r.Latencies {
			m[p.Fixture] = p.Size
		}
	}
	return m
}

// ratio guards the zero baseline: a benchmark that reported 0 ns/op yields no
// ratio at all rather than +Inf, and floatSpread then drops it.
func ratio(arm, base float64) float64 {
	if base == 0 {
		return math.NaN()
	}
	return arm / base
}

// floatSpread reduces the per-repeat values to median and min–max.
//
// NaN sorts unpredictably and propagates through the median, so one degenerate
// repeat would erase the whole cell — drop them instead, as
// writepath/aggregate.go does. Infinities are dropped for the same reason.
func floatSpread(values []float64) FloatSpread {
	sorted := make([]float64, 0, len(values))
	for _, v := range values {
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			sorted = append(sorted, v)
		}
	}
	if len(sorted) == 0 {
		return FloatSpread{}
	}
	slices.Sort(sorted)
	return FloatSpread{
		Median: medianFloat(sorted),
		Min:    sorted[0],
		Max:    sorted[len(sorted)-1],
		Count:  len(sorted),
	}
}

// medianFloat takes the mean of the middle pair for an even count. Repeats are
// meant to be odd (k = 5), so this only applies when a repeat was lost.
func medianFloat(sorted []float64) float64 {
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

// sortCells puts rows in reporting order: fixtures in the order AllFixtures()
// declares them (small → large, which is what the tables read as), then modes
// in Modes order, then stage. Anything unrecognised sorts after the known
// values, alphabetically, so a fixture added to a result file without being
// added to the code still appears instead of landing in an arbitrary slot.
func sortCells[T any](rows []T, key func(T) cellKey) {
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := key(rows[i]), key(rows[j])
		if r := cmpRank(fixtureRank(a.fixture), fixtureRank(b.fixture), a.fixture, b.fixture); r != 0 {
			return r < 0
		}
		if r := cmpRank(modeRank(a.mode), modeRank(b.mode), a.mode, b.mode); r != 0 {
			return r < 0
		}
		return cmpRank(stageRank(a.stage), stageRank(b.stage), a.stage, b.stage) < 0
	})
}

func cmpRank(ra, rb int, a, b string) int {
	if ra != rb {
		return ra - rb
	}
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func fixtureRank(name string) int {
	for i, f := range AllFixtures() {
		if f.Name == name {
			return i
		}
	}
	return len(AllFixtures())
}

func modeRank(mode string) int {
	for i, m := range Modes {
		if string(m) == mode {
			return i
		}
	}
	return len(Modes)
}

// stageRank orders both stage vocabularies: encode before decode for
// throughput, p50 before p95 before mean for latency ratios.
func stageRank(stage string) int {
	for i, s := range []string{"encode", "decode", "p50", "p95", "mean"} {
		if s == stage {
			return i
		}
	}
	return 5
}
