package ordering

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Spread is one statistic over the k repeats of a configuration: the median is
// the reported value, Min and Max bound the run-to-run dispersion.
//
// A single sweep cannot separate a real effect from run-to-run noise — the
// write-path evaluation found single-run p95/p99 deltas that turned out to be
// noise — so the latency figures are reported the same way: median of k with the
// range beside it, never a lone number. For k = 1 all three are the one
// measurement and the renderer omits the range rather than printing a
// zero-width one.
type Spread struct {
	Median time.Duration
	Min    time.Duration
	Max    time.Duration
}

// spread folds a set of per-repeat values into a median and a range.
func spread(values []time.Duration) Spread {
	if len(values) == 0 {
		return Spread{}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	mid := len(sorted) / 2
	median := sorted[mid]
	if len(sorted)%2 == 0 {
		// Repeats are meant to be odd (k = 3 or 5), so this only applies when a
		// repeat was lost.
		median = (sorted[mid-1] + sorted[mid]) / 2
	}
	return Spread{Median: median, Min: sorted[0], Max: sorted[len(sorted)-1]}
}

// LatencyCell is one (concurrency, arm) cell over every repeat of one
// configuration.
type LatencyCell struct {
	Concurrency int
	Arm         Arm
	// Repeats is how many result files contributed. It is per cell rather than
	// per configuration so that a hand-assembled results directory covering
	// different concurrency sets cannot report a k its rows do not support.
	Repeats int
	// Samples, Negative and Unmatched are summed across repeats, not
	// medianed: they are counts of events, and a median would hide a single
	// repeat in which half the arm's events went missing.
	Samples   int
	Negative  int
	Unmatched int
	P50       Spread
	P95       Spread
	P99       Spread
	// ReaderLagP50 is the bound on the under-report, spread over the repeats.
	// It belongs to the ground truth rather than the arm, so both arms of a
	// cell carry the same one.
	ReaderLagP50 Spread
	// ReaderLagSamples is summed across repeats. Zero means no log record
	// carried a database-side instant and the bound is unavailable — not that
	// the lag is zero.
	ReaderLagSamples int
	// Spans is the adapter's pipeline decomposition, spread over the repeats.
	// Empty when no repeat of the cell carried span data (the MongoDB basyx
	// arm never does).
	Spans SpanCell
}

// SpanCell is one cell's pipeline decomposition folded across repeats.
type SpanCell struct {
	// Collected is true only when at least one repeat contributed span data and
	// none failed to collect. "No repeat carried spans" is not a successful
	// collection of nothing, and reporting it as one would let an empty
	// decomposition pass for a measured one.
	Collected bool `json:"collected"`
	// SpansDropped sums SpanStats.SpansDropped across repeats.
	SpansDropped int64 `json:"spans_dropped,omitempty"`
	// Repeats is how many repeats contributed span data.
	Repeats int `json:"repeats"`
	// Commits, UnmatchedCommits, OrphanSpans, DuplicateCommits and
	// UnkeyableCommits are summed across repeats.
	Commits          int `json:"commits"`
	UnmatchedCommits int `json:"unmatched_commits"`
	OrphanSpans      int `json:"orphan_spans"`
	// DuplicateCommits counts ground-truth commits whose join identity
	// collided with an earlier one and were therefore folded together. It is
	// carried through the aggregation and rendered for the same reason it is
	// counted at all: a collision shrinks the population silently, and the
	// count is the only place that says so.
	DuplicateCommits int `json:"duplicate_commits"`
	// UnkeyableCommits counts ground-truth entries that carried nothing to join
	// on. See the field of the same name on SpanStats.
	UnkeyableCommits int `json:"unkeyable_commits"`
	// Pipeline is the per-commit total across phases, spread over the repeats.
	// Held against the cell's end-to-end latency it shows how much of that
	// latency the decomposition actually accounts for.
	Pipeline Spread `json:"pipeline"`
	// Phases carries one entry per phase observed in any repeat.
	Phases map[Phase]PhaseCell `json:"phases"`
}

// PhaseCell is one phase's decomposition across the repeats of a cell.
type PhaseCell struct {
	// Repeats is how many repeats recorded the phase; Samples the total
	// commit count across them.
	Repeats int `json:"repeats"`
	Samples int `json:"samples"`
	// P50 is the median (with range) of the per-repeat p50 durations — the
	// same shape every other latency figure in this report takes.
	P50 Spread `json:"p50"`
	// Share is the median (with range) of the per-repeat share of total
	// pipeline time.
	Share RatioSpread `json:"share"`
}

// RatioSpread is the median with range of a per-repeat ratio, the float
// counterpart of Spread.
type RatioSpread struct {
	Median float64 `json:"median"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
}

// ratioSpread folds a set of per-repeat ratios into a median and a range.
func ratioSpread(values []float64) RatioSpread {
	if len(values) == 0 {
		return RatioSpread{}
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	mid := len(sorted) / 2
	median := sorted[mid]
	if len(sorted)%2 == 0 {
		median = (sorted[mid-1] + sorted[mid]) / 2
	}
	return RatioSpread{Median: median, Min: sorted[0], Max: sorted[len(sorted)-1]}
}

// LatencyAggregate is every repeat of one configuration label, folded together.
type LatencyAggregate struct {
	Config    string
	Backend   Backend
	Transport Transport
	// Workload is the workload every run of the label drove, taken from the
	// first contributing run. Empty for files written before it was recorded —
	// they were all the value sweep.
	Workload string
	// SubmodelBytes is the dataset size the label ran at, taken from the first
	// contributing run that stated one. Zero when no contributing run did; the
	// size axis renders only aggregates that carry it.
	SubmodelBytes int
	Repeats       int
	// StackStarts is how many distinct stack starts the repeats were measured
	// on, counted over the repeats that recorded one. UnknownStackStarts is
	// how many repeats did not (files written before the field existed).
	// StackStarts < Repeats with no unknowns means some repeats shared a stack
	// and are not independent replicates — see SharesStackStarts.
	StackStarts        int
	UnknownStackStarts int
	// GateClean is false if the single-session sanity gate of *any* repeat
	// reported a defect. It is carried here because it decides whether the
	// latency figures may be read at all: a harness that cannot get concurrency
	// 1 right is timing its own faults.
	GateClean bool
	Cells     []LatencyCell
	// Rates is the fixed write rate per level every run of the aggregate ran
	// at (Result.Rates), empty for closed loop. It is part of the aggregate's
	// key: two runs under one label at different rates are two aggregates.
	Rates []float64
	// Writes is the client side per concurrency level, for workloads that
	// time their writes (pcn); empty otherwise.
	Writes []WriteCell
	// RateNotHeld counts the measured cells over all repeats that missed
	// their target rate (WriteStats.RateHeld). Non-zero means some cell ran
	// at another rate than the aggregate states, so the arms are not
	// compared at the stated load. The gate is not counted here: it is no
	// cell of the comparison.
	RateNotHeld int
	// GateRateNotHeld counts the repeats whose gate missed its target rate,
	// and GateRate is that rate (the largest, should repeats differ). A gate
	// off its rate puts the acceptance check under another load than stated,
	// not the comparison.
	GateRateNotHeld int
	GateRate        float64
}

// WriteCell is one concurrency level's client-side write time over the
// repeats: the median of the repeats' percentiles with their range, and the
// achieved write rate.
type WriteCell struct {
	Concurrency  int
	Repeats      int
	Samples      int
	TargetRate   float64
	P50          Spread
	P95          Spread
	P99          Spread
	AchievedRate []float64
	Late         int
}

// AggregateLatency groups results by configuration label and folds each label's
// repeats into one aggregate, sorted by label, then concurrency, then arm.
//
// Only the sweep cells are aggregated. The sanity gate is not a measurement —
// it is the precondition for reading one — so it contributes its verdict and
// not its numbers.
func AggregateLatency(results []Result) []LatencyAggregate {
	byKey := map[string][]Result{}
	for _, r := range results {
		k := aggregateKey(r)
		byKey[k] = append(byKey[k], r)
	}
	keys := slices.Sorted(maps.Keys(byKey))

	aggs := make([]LatencyAggregate, 0, len(keys))
	for _, k := range keys {
		runs := byKey[k]
		agg := aggregateLatencyLabel(runs[0].Config, runs)
		agg.Rates = runs[0].Rates
		aggs = append(aggs, agg)
	}
	return aggs
}

// cellKey identifies a cell across repeats. Concurrency alone would merge the
// two arms of a MongoDB run into one distribution.
type cellKey struct {
	concurrency int
	arm         Arm
}

func aggregateLatencyLabel(label string, runs []Result) LatencyAggregate {
	agg := LatencyAggregate{Config: label, Repeats: len(runs), GateClean: true}
	starts := map[string]bool{}

	var order []cellKey
	byCell := map[cellKey][]ArmResult{}
	lagByCell := map[cellKey][]ReaderLag{}
	for _, r := range runs {
		if agg.Backend == "" {
			agg.Backend = r.Backend
		}
		if agg.Transport == "" {
			agg.Transport = r.Transport
		}
		if agg.Workload == "" {
			agg.Workload = r.Workload
		}
		if agg.SubmodelBytes == 0 {
			agg.SubmodelBytes = r.SubmodelBytes
		}
		if r.StackStart == "" {
			agg.UnknownStackStarts++
		} else {
			starts[r.StackStart] = true
		}
		for _, arm := range r.Gate.Arms {
			if !arm.GateClean() {
				agg.GateClean = false
			}
		}
		for _, c := range r.Cells {
			for _, arm := range c.Arms {
				key := cellKey{concurrency: c.Concurrency, arm: arm.Arm}
				if _, seen := byCell[key]; !seen {
					order = append(order, key)
				}
				byCell[key] = append(byCell[key], arm)
				lagByCell[key] = append(lagByCell[key], c.ReaderLag)
			}
		}
	}
	slices.SortFunc(order, func(a, b cellKey) int {
		if a.concurrency != b.concurrency {
			return a.concurrency - b.concurrency
		}
		return strings.Compare(string(a.arm), string(b.arm))
	})

	agg.StackStarts = len(starts)

	for _, key := range order {
		agg.Cells = append(agg.Cells, aggregateLatencyCell(key, byCell[key], lagByCell[key]))
	}
	agg.Writes, agg.RateNotHeld = aggregateWrites(runs)
	agg.GateRateNotHeld, agg.GateRate = gateRateNotHeld(runs)
	return agg
}

// SharesStackStarts reports whether repeats of a PostgreSQL label are known to
// have shared a stack start: fewer distinct starts than repeats that recorded
// one. The median is then taken over pseudo-replicates, and the per-start
// variance of the replica's COMMIT is invisible to the range. Only PostgreSQL
// is checked: that is where the per-start variance was found (#225), and
// run-ordering.sh gives each repeat its own start only there.
func (a LatencyAggregate) SharesStackStarts() bool {
	return a.Backend == BackendPostgres && a.StackStarts < a.Repeats-a.UnknownStackStarts
}

func aggregateLatencyCell(key cellKey, arms []ArmResult, lags []ReaderLag) LatencyCell {
	out := LatencyCell{Concurrency: key.concurrency, Arm: key.arm, Repeats: len(arms)}
	p50s := make([]time.Duration, 0, len(arms))
	p95s := make([]time.Duration, 0, len(arms))
	p99s := make([]time.Duration, 0, len(arms))
	for _, a := range arms {
		out.Samples += a.Latency.Samples
		out.Negative += a.Latency.Negative
		out.Unmatched += a.Latency.Unmatched
		p50s = append(p50s, a.Latency.P50)
		p95s = append(p95s, a.Latency.P95)
		p99s = append(p99s, a.Latency.P99)
	}
	out.P50, out.P95, out.P99 = spread(p50s), spread(p95s), spread(p99s)
	out.Spans = aggregateSpanCell(arms)

	// A repeat whose log records carried no database instant contributes no
	// lag sample. Folding its zero in would report a tighter bound than the
	// data supports, so it is left out of the spread entirely.
	lagP50s := make([]time.Duration, 0, len(lags))
	for _, l := range lags {
		out.ReaderLagSamples += l.Samples
		if l.Samples > 0 {
			lagP50s = append(lagP50s, l.P50)
		}
	}
	out.ReaderLagP50 = spread(lagP50s)
	return out
}

// aggregateSpanCell folds the adapter arms' per-repeat decompositions into the
// cell's SpanCell. Repeats that carried no span data (collection failed, or
// the arm is not the adapter) contribute nothing; one failed collection marks
// the whole cell as incomplete.
func aggregateSpanCell(arms []ArmResult) SpanCell {
	var out SpanCell
	out.Phases = map[Phase]PhaseCell{}
	p50s := map[Phase][]time.Duration{}
	shares := map[Phase][]float64{}
	pipelines := make([]time.Duration, 0, len(arms))
	failed := false
	for _, a := range arms {
		s := a.Spans
		if s == nil {
			continue
		}
		out.SpansDropped += s.SpansDropped
		if !s.Collected {
			failed = true
			continue
		}
		out.Repeats++
		out.Commits += s.Commits
		out.UnmatchedCommits += s.UnmatchedCommits
		out.OrphanSpans += s.OrphanSpans
		out.DuplicateCommits += s.DuplicateCommits
		out.UnkeyableCommits += s.UnkeyableCommits
		pipelines = append(pipelines, s.Pipeline.P50)
		for phase, ps := range s.Phases {
			pc := out.Phases[phase]
			pc.Repeats++
			pc.Samples += ps.Samples
			out.Phases[phase] = pc
			p50s[phase] = append(p50s[phase], ps.P50)
			shares[phase] = append(shares[phase], ps.Share)
		}
	}
	// A cell is collected when something was collected and nothing failed.
	out.Collected = out.Repeats > 0 && !failed
	out.Pipeline = spread(pipelines)
	for phase, pc := range out.Phases {
		pc.P50 = spread(p50s[phase])
		pc.Share = ratioSpread(shares[phase])
		out.Phases[phase] = pc
	}
	return out
}

// aggregateKey is the label plus the fixed write rates. run-ordering.sh puts
// the rates on the label too; keying on them here as well keeps a mislabelled
// directory from folding a closed-loop run into a fixed-rate one.
func aggregateKey(r Result) string {
	if len(r.Rates) == 0 {
		return r.Config
	}
	parts := make([]string, len(r.Rates))
	for i, v := range r.Rates {
		parts[i] = strconv.FormatFloat(v, 'g', -1, 64)
	}
	return r.Config + "@rate=" + strings.Join(parts, ",")
}

// aggregateWrites folds the measured cells' WriteStats per concurrency level
// and counts the cells that missed their rate. The gate is left out (see
// gateRateNotHeld).
func aggregateWrites(runs []Result) (cells []WriteCell, notHeld int) {
	byLevel := map[int][]*WriteStats{}
	var levels []int
	for _, r := range runs {
		for _, c := range r.Cells {
			if c.Write == nil {
				continue
			}
			if !c.Write.RateHeld {
				notHeld++
			}
			if _, seen := byLevel[c.Concurrency]; !seen {
				levels = append(levels, c.Concurrency)
			}
			byLevel[c.Concurrency] = append(byLevel[c.Concurrency], c.Write)
		}
	}
	slices.Sort(levels)
	for _, n := range levels {
		ws := byLevel[n]
		wc := WriteCell{Concurrency: n, Repeats: len(ws), TargetRate: ws[0].TargetRate}
		p50s := make([]time.Duration, 0, len(ws))
		p95s := make([]time.Duration, 0, len(ws))
		p99s := make([]time.Duration, 0, len(ws))
		for _, w := range ws {
			wc.Samples += w.Samples
			wc.Late += w.Late
			wc.AchievedRate = append(wc.AchievedRate, w.AchievedRate)
			p50s, p95s, p99s = append(p50s, w.P50), append(p95s, w.P95), append(p99s, w.P99)
		}
		wc.P50, wc.P95, wc.P99 = spread(p50s), spread(p95s), spread(p99s)
		cells = append(cells, wc)
	}
	return cells, notHeld
}

// gateRateNotHeld counts the repeats whose gate missed its target rate and
// returns the largest of their target rates.
func gateRateNotHeld(runs []Result) (notHeld int, rate float64) {
	for _, r := range runs {
		if w := r.Gate.Write; w != nil && !w.RateHeld {
			notHeld++
			rate = max(rate, w.TargetRate)
		}
	}
	return notHeld, rate
}

// hasArm reports whether any cell of the aggregate belongs to arm.
func (a LatencyAggregate) hasArm(arm Arm) bool {
	for _, c := range a.Cells {
		if c.Arm == arm {
			return true
		}
	}
	return false
}
