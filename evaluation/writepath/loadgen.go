package writepath

import (
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// patcher is the slice of matrix.BasyxAPI the load generator needs.
type patcher interface {
	PatchElementValue(submodelID string, value any, path ...string) error
}

// CellResult is one measured sweep cell: a fixed number of PATCH ops driven
// closed-loop at one concurrency level.
type CellResult struct {
	Concurrency int
	Ops         int
	// Errors is always 0 under the abort-on-error policy (a failing arm must
	// not silently produce numbers); the field is kept so the result schema
	// stays stable if that policy ever changes.
	Errors int
	P50    time.Duration
	P95    time.Duration
	P99    time.Duration
	// Throughput is sustained ops/s: measured ops divided by the wall-clock
	// duration of the measured phase (warmup excluded).
	Throughput float64
	Duration   time.Duration
}

// LoadGen drives closed-loop PATCH load over a fixed working set. It keeps
// one write counter PER TARGET, spanning cells: values must be monotonic per
// element so that every write changes the stored value — a global counter
// would hand each target a fixed parity under round-robin (making xs:boolean
// writes no-ops whenever the working set size is even), and per-cell counters
// would let the next cell's first write repeat the previous cell's value.
type LoadGen struct {
	api      patcher
	targets  []Target
	counters []atomic.Uint64
}

// NewLoadGen returns a LoadGen over the discovered working set.
func NewLoadGen(api patcher, targets []Target) *LoadGen {
	return &LoadGen{api: api, targets: targets, counters: make([]atomic.Uint64, len(targets))}
}

// renderable reports whether renderValue produces lexically valid values for
// valueType. Discovery must skip Properties of any other type (xs:dateTime,
// xs:hexBinary, ...): a backend that validates $value lexically would abort
// the cell mid-run of an expensive arm.
// Renderable exposes renderable to dataset scanners that pick PATCH targets
// off disk instead of discovering them over the API. They must apply this
// package's rule rather than keep a second copy of the list, which would drift
// from renderValue and fail an expensive arm mid-run.
func Renderable(valueType string) bool { return renderable(valueType) }

func renderable(valueType string) bool {
	switch valueType {
	case "xs:int", "xs:integer", "xs:long", "xs:short", "xs:byte",
		"xs:unsignedInt", "xs:unsignedLong", "xs:unsignedShort", "xs:unsignedByte",
		"xs:nonNegativeInteger", "xs:positiveInteger",
		"xs:double", "xs:float", "xs:decimal",
		"xs:boolean",
		"xs:string", "":
		return true
	}
	return false
}

// renderValue renders a target's per-target counter as a Property $value
// body for valueType. Numeric and string renderings are unique per counter;
// xs:boolean alternates with the counter's parity, which still changes the
// element's value on every write because the counter is per-target.
func renderValue(valueType string, counter uint64) string {
	switch valueType {
	case "xs:int", "xs:integer", "xs:long", "xs:short", "xs:byte",
		"xs:unsignedInt", "xs:unsignedLong", "xs:unsignedShort", "xs:unsignedByte",
		"xs:nonNegativeInteger", "xs:positiveInteger":
		return strconv.FormatUint(counter, 10)
	case "xs:double", "xs:float", "xs:decimal":
		return strconv.FormatUint(counter, 10) + ".0"
	case "xs:boolean":
		if counter%2 == 1 {
			return "true"
		}
		return "false"
	default:
		return "v-" + strconv.FormatUint(counter, 10)
	}
}

// runPhase drives ops PATCHes closed-loop with concurrency workers, picking
// targets round-robin by op index. It returns the per-op latencies. The first
// error aborts the phase — a failing arm must not silently produce numbers.
func (g *LoadGen) runPhase(concurrency, ops int) ([]time.Duration, error) {
	var (
		opIdx     atomic.Int64
		stop      atomic.Bool
		wg        sync.WaitGroup
		mu        sync.Mutex
		latencies = make([]time.Duration, 0, ops)
		firstErr  error
	)
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, ops/concurrency+1)
			for !stop.Load() {
				i := opIdx.Add(1) - 1
				if i >= int64(ops) {
					break
				}
				ti := i % int64(len(g.targets))
				t := g.targets[ti]
				value := renderValue(t.ValueType, g.counters[ti].Add(1))
				start := time.Now()
				err := g.api.PatchElementValue(t.SubmodelID, value, t.ElementPath)
				local = append(local, time.Since(start))
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					stop.Store(true)
					break
				}
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return latencies, nil
}

// RunCell measures one sweep cell: warmupOps discarded PATCHes (JVM warmup)
// followed by ops measured PATCHes, both closed-loop at the given
// concurrency. Any PATCH error aborts the cell.
func (g *LoadGen) RunCell(concurrency, warmupOps, ops int) (CellResult, error) {
	if len(g.targets) == 0 {
		return CellResult{}, fmt.Errorf("writepath: run cell: empty working set")
	}
	if _, err := g.runPhase(concurrency, warmupOps); err != nil {
		return CellResult{}, fmt.Errorf("writepath: cell N=%d warmup: %w", concurrency, err)
	}
	start := time.Now()
	latencies, err := g.runPhase(concurrency, ops)
	elapsed := time.Since(start)
	if err != nil {
		return CellResult{}, fmt.Errorf("writepath: cell N=%d: %w", concurrency, err)
	}
	p50, p95, p99 := Percentiles(latencies)
	return CellResult{
		Concurrency: concurrency,
		Ops:         len(latencies),
		P50:         p50,
		P95:         p95,
		P99:         p99,
		Throughput:  float64(len(latencies)) / elapsed.Seconds(),
		Duration:    elapsed,
	}, nil
}

// RunSweep runs one cell per concurrency level, logging each cell as it
// completes via logf (e.g. testing.T.Logf).
func (g *LoadGen) RunSweep(concurrency []int, warmupOps, ops int, logf func(format string, args ...any)) ([]CellResult, error) {
	cells := make([]CellResult, 0, len(concurrency))
	for _, n := range concurrency {
		cell, err := g.RunCell(n, warmupOps, ops)
		if err != nil {
			return nil, err
		}
		logf("N=%-3d p50=%-12v p95=%-12v p99=%-12v throughput=%.1f ops/s (%d ops in %v)",
			cell.Concurrency, cell.P50, cell.P95, cell.P99, cell.Throughput, cell.Ops, cell.Duration.Round(time.Millisecond))
		cells = append(cells, cell)
	}
	return cells, nil
}
