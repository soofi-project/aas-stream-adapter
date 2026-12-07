package ordering

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"
	"time"
)

// virtualClock is a clock the pacing tests drive by hand, so no test depends
// on how precisely the host sleeps (Windows sleeps in coarse steps).
type virtualClock struct {
	mu  sync.Mutex
	t   time.Time
	due []time.Time // every sleepUntil target, in call order
	// frozen keeps sleepUntil from moving the clock. One shared virtual clock
	// serialises concurrent sessions: a session sleeping to a later slot would
	// push the clock past the earlier slots of sessions not yet scheduled and
	// make them late, which real concurrent sessions are not.
	frozen bool
	// tick moves the clock forward on every now(), standing in for the time
	// a real clock passes between two readings (goroutine start-up included).
	tick time.Duration
}

func newVirtualClock() *virtualClock {
	return &virtualClock{t: time.Date(2026, 12, 6, 23, 0, 0, 0, time.UTC)}
}

func (c *virtualClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(c.tick)
	return c.t
}

func (c *virtualClock) sleepUntil(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.due = append(c.due, t)
	if !c.frozen && t.After(c.t) {
		c.t = t
	}
}

func (c *virtualClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// clockedAPI is a pcnAPI whose record POSTs take post on the virtual clock and
// which records the submodel each POST went to.
type clockedAPI struct {
	clock *virtualClock
	post  time.Duration
	// extra adds time to the POST with that index (0-based, in call order).
	extra   map[int]time.Duration
	mu      sync.Mutex
	targets []string
}

func (a *clockedAPI) CreateSubmodel(any) error { return nil }

func (a *clockedAPI) CreateElement(submodelID string, _ any, _ ...string) error {
	a.mu.Lock()
	extra := a.extra[len(a.targets)]
	a.targets = append(a.targets, submodelID)
	a.mu.Unlock()
	a.clock.advance(a.post + extra)
	return nil
}

// pacedPCN returns a prepared PCN workload on the virtual clock.
func pacedPCN(t *testing.T, k int, rate float64, post time.Duration, levels ...int) (*PCNWorkload, *virtualClock, *clockedAPI) {
	t.Helper()
	clock := newVirtualClock()
	api := &clockedAPI{clock: clock, post: post}
	w := NewPCNWorkload(api, k)
	w.now, w.sleepUntil = clock.now, clock.sleepUntil
	w.SetRate(func(int) float64 { return rate })
	cfg := Config{Concurrency: levels, SubmodelID: "urn:sm:dataset", ElementPath: DefaultElementPath}
	if err := w.Prepare(nil, &cfg); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	return w, clock, api
}

// One session at 10 writes/s with instant POSTs: POST j waits for start +
// pacingLead + j*100 ms, none is late, and the cell holds its rate.
func TestPCNRate_SlotsAreHeld(t *testing.T) {
	w, clock, _ := pacedPCN(t, 2, 10, 0, 1)
	start := clock.now()
	phase, err := w.Run(1, 5)
	if err != nil {
		t.Fatal(err)
	}
	if phase.Late != 0 || phase.TargetRate != 10 {
		t.Errorf("late=%d target=%v, want 0 and 10", phase.Late, phase.TargetRate)
	}
	if len(clock.due) != 5 {
		t.Fatalf("waited %d times, want 5", len(clock.due))
	}
	for j, due := range clock.due {
		if want := start.Add(pacingLead + time.Duration(j)*100*time.Millisecond); !due.Equal(want) {
			t.Errorf("slot %d at %v, want %v", j, due.Sub(start), want.Sub(start))
		}
	}
	if len(phase.Requests) != 5 {
		t.Errorf("timed %d POSTs, want 5", len(phase.Requests))
	}
}

// Slot j goes to session j mod S, so every slot of the cell is used exactly
// once and each session still writes only to the submodels it owns.
func TestPCNRate_SlotsAreSpreadOverSessions(t *testing.T) {
	w, clock, api := pacedPCN(t, 3, 30, 0, 3)
	clock.frozen = true
	start := clock.now()
	if _, err := w.Run(3, 9); err != nil {
		t.Fatal(err)
	}
	// Slot index of every wait, rounded: the slot times are float arithmetic
	// and land nanoseconds off an integer multiple of 1s/30.
	seen := map[int]int{}
	for _, due := range clock.due {
		seen[int(math.Round((due.Sub(start)-pacingLead).Seconds()*30))]++
	}
	for j := 0; j < 9; j++ {
		if seen[j] != 1 {
			t.Errorf("slot %d used %d times, want 1 (slots %v)", j, seen[j], seen)
		}
	}
	perSubmodel := map[string]int{}
	for _, id := range api.targets {
		perSubmodel[id]++
	}
	if len(perSubmodel) != 3 {
		t.Errorf("POSTs went to %d submodels, want 3 (one per session)", len(perSubmodel))
	}
	for id, n := range perSubmodel {
		if n != 3 {
			t.Errorf("submodel %s got %d POSTs, want 3", id, n)
		}
	}
}

// A POST slower than the slot interval makes every following POST late: the
// session sends at once instead of waiting, counts it, and the cell misses its
// rate.
func TestPCNRate_SlowPostsAreLate(t *testing.T) {
	w, _, _ := pacedPCN(t, 1, 10, 200*time.Millisecond, 1)
	phase, err := w.Run(1, 5)
	if err != nil {
		t.Fatal(err)
	}
	if phase.Late != 4 {
		t.Errorf("late = %d, want 4 (all but the first)", phase.Late)
	}
	for i, d := range phase.Requests {
		if d != 200*time.Millisecond {
			t.Errorf("POST %d timed %v, want 200ms", i, d)
		}
	}
	if ws := NewWriteStats(phase); ws.RateHeld {
		t.Errorf("rate held with %d of %d POSTs late at %.1f/s for 10/s", ws.Late, ws.Samples, ws.AchievedRate)
	}
}

// The achieved rate is measured between the send starts: a slow answer to
// the last POST does not lower it, so a cell whose writes all left on time
// holds its rate.
func TestPCNRate_SlowLastPostKeepsTheRate(t *testing.T) {
	w, _, api := pacedPCN(t, 1, 10, 0, 1)
	api.extra = map[int]time.Duration{4: 2 * time.Second}
	phase, err := w.Run(1, 5)
	if err != nil {
		t.Fatal(err)
	}
	ws := NewWriteStats(phase)
	if math.Abs(ws.AchievedRate-10) > 1e-6 || ws.Late != 0 || !ws.RateHeld {
		t.Errorf("achieved %.3f/s late %d held %v, want 10/s, 0, held", ws.AchievedRate, ws.Late, ws.RateHeld)
	}
}

// A cell of one POST has no interval to measure a rate over. Its achieved
// rate is zero, the late count alone decides, and the stats still encode.
func TestPCNRate_SinglePostIsJudgedByLateAlone(t *testing.T) {
	w, _, _ := pacedPCN(t, 1, 10, time.Second, 1)
	phase, err := w.Run(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	ws := NewWriteStats(phase)
	if ws.AchievedRate != 0 || !ws.RateHeld {
		t.Errorf("achieved %v held %v, want 0 and held", ws.AchievedRate, ws.RateHeld)
	}
	if _, err := json.Marshal(ws); err != nil {
		t.Errorf("encoding: %v", err)
	}
}

// Sends at one instant (a frozen clock and instant POSTs) give no interval
// either: no infinite rate, which JSON cannot encode.
func TestPCNRate_ZeroSendSpanEncodes(t *testing.T) {
	ws := NewWriteStats(PhaseResult{Requests: []time.Duration{time.Millisecond, time.Millisecond}, TargetRate: 10})
	if ws.AchievedRate != 0 || !ws.RateHeld {
		t.Errorf("achieved %v held %v, want 0 and held", ws.AchievedRate, ws.RateHeld)
	}
	if _, err := json.Marshal(ws); err != nil {
		t.Errorf("encoding: %v", err)
	}
}

// A real clock passes time between the cell's start and a session's first
// reading of it, here 2 ms per reading, more than lateTolerance. The first
// slot lies pacingLead ahead of the start, so that time does not make it late.
func TestPCNRate_FirstSlotIsNotLate(t *testing.T) {
	w, clock, _ := pacedPCN(t, 3, 30, 0, 3)
	clock.frozen = true
	clock.tick = 2 * time.Millisecond
	phase, err := w.Run(3, 9)
	if err != nil {
		t.Fatal(err)
	}
	if phase.Late != 0 {
		t.Errorf("late = %d, want 0: the clock moved %v per reading, far less than the lead", phase.Late, clock.tick)
	}
}

// A write that starts within lateTolerance of its slot is on time; one that
// starts later is late.
func TestPCNRate_LateTolerance(t *testing.T) {
	for _, tc := range []struct {
		over time.Duration
		want int
	}{
		{over: lateTolerance - 100*time.Microsecond, want: 0},
		{over: lateTolerance + 100*time.Microsecond, want: 1},
	} {
		// The first POST overruns the 100 ms slot interval by over, so the
		// second starts over past its slot.
		w, _, _ := pacedPCN(t, 1, 10, 100*time.Millisecond+tc.over, 1)
		phase, err := w.Run(1, 2)
		if err != nil {
			t.Fatal(err)
		}
		if phase.Late != tc.want {
			t.Errorf("overrun %v: late = %d, want %d", tc.over, phase.Late, tc.want)
		}
	}
}

// Rate 0 is closed loop as before: no waiting, no late POSTs, every POST still
// timed.
func TestPCNRate_ZeroIsClosedLoop(t *testing.T) {
	w, clock, _ := pacedPCN(t, 2, 0, 5*time.Millisecond, 2)
	phase, err := w.Run(2, 6)
	if err != nil {
		t.Fatal(err)
	}
	if len(clock.due) != 0 || phase.Late != 0 || phase.TargetRate != 0 {
		t.Errorf("waits=%d late=%d target=%v, want none in closed loop", len(clock.due), phase.Late, phase.TargetRate)
	}
	if len(phase.Requests) != 6 {
		t.Errorf("timed %d POSTs, want 6", len(phase.Requests))
	}
	if ws := NewWriteStats(phase); ws == nil || !ws.RateHeld {
		t.Errorf("closed loop must count as rate held, got %+v", ws)
	}
}

func TestParseRates(t *testing.T) {
	levels := []int{1, 10}
	for _, tc := range []struct {
		raw      string
		workload WorkloadKind
		want     []float64
		err      string
	}{
		{raw: "", workload: WorkloadPCN},
		{raw: "0", workload: WorkloadPCN},
		{raw: "0,0", workload: WorkloadPCN},
		{raw: "40", workload: WorkloadPCN, want: []float64{40}},
		{raw: " 40 , 100 ", workload: WorkloadPCN, want: []float64{40, 100}},
		{raw: "40,100,200", workload: WorkloadPCN, err: "3 values for 2 concurrency levels"},
		{raw: "-1", workload: WorkloadPCN, err: "finite and >= 0"},
		{raw: "NaN", workload: WorkloadPCN, err: "finite and >= 0"},
		{raw: "fast", workload: WorkloadPCN, err: "ORDERING_RATE"},
		{raw: "40", workload: WorkloadValueSweep, err: "only implemented for ORDERING_WORKLOAD=pcn"},
		{raw: "", workload: WorkloadValueSweep},
	} {
		got, err := parseRates(tc.raw, levels, tc.workload)
		switch {
		case tc.err != "":
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Errorf("%q/%s: err = %v, want %q", tc.raw, tc.workload, err, tc.err)
			}
		case err != nil:
			t.Errorf("%q/%s: %v", tc.raw, tc.workload, err)
		case len(got) != len(tc.want):
			t.Errorf("%q: rates = %v, want %v", tc.raw, got, tc.want)
		default:
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("%q: rates = %v, want %v", tc.raw, got, tc.want)
				}
			}
		}
	}
}

func TestLoadConfigReadsTheRate(t *testing.T) {
	cfg, err := LoadConfig(env(map[string]string{
		"ORDERING_WORKLOAD": "pcn", "ORDERING_CONCURRENCY": "1,10", "ORDERING_RATE": "40,100"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Rates) != 2 || cfg.Rates[1] != 100 {
		t.Errorf("Rates = %v, want [40 100]", cfg.Rates)
	}
	if _, err := LoadConfig(env(map[string]string{"ORDERING_RATE": "40"})); err == nil {
		t.Error("ORDERING_RATE on the value sweep was accepted")
	}
}

func TestRateFor(t *testing.T) {
	cfg := Config{Concurrency: []int{1, 10}, Rates: []float64{40, 100}}
	if got := cfg.RateFor(10); got != 100 {
		t.Errorf("RateFor(10) = %v, want 100", got)
	}
	if got := cfg.RateFor(1); got != 40 {
		t.Errorf("RateFor(1) = %v (the gate), want 40", got)
	}
	noOne := Config{Concurrency: []int{10, 5}, Rates: []float64{100, 60}}
	if got := noOne.RateFor(1); got != 60 {
		t.Errorf("gate without level 1 takes the lowest level's rate: got %v, want 60", got)
	}
	if got := (Config{Concurrency: []int{1, 10}, Rates: []float64{50}}).RateFor(10); got != 50 {
		t.Errorf("one value applies to every level: got %v, want 50", got)
	}
	if got := (Config{Concurrency: []int{1}}).RateFor(1); got != 0 {
		t.Errorf("no rates is closed loop: got %v, want 0", got)
	}
}

// A single rate is written out per level, so "40" and "40,40" over two levels
// store the same rates and, under one label,
// give the same result-file rates and with them one aggregate key.
func TestRatesPerLevel(t *testing.T) {
	levels := []int{1, 10}
	one, err := parseRates("40", levels, WorkloadPCN)
	if err != nil {
		t.Fatal(err)
	}
	two, err := parseRates("40,40", levels, WorkloadPCN)
	if err != nil {
		t.Fatal(err)
	}
	a := Config{Concurrency: levels, Rates: one}.RatesPerLevel()
	b := Config{Concurrency: levels, Rates: two}.RatesPerLevel()
	if len(a) != 2 || a[0] != 40 || a[1] != 40 {
		t.Errorf("RatesPerLevel of 40 = %v, want [40 40]", a)
	}
	if ka, kb := aggregateKey(Result{Config: "x", Rates: a}), aggregateKey(Result{Config: "x", Rates: b}); ka != kb {
		t.Errorf("keys differ: %q vs %q", ka, kb)
	}
	if got := (Config{Concurrency: []int{10, 1}, Rates: []float64{100, 40}}).RatesPerLevel(); got[0] != 100 || got[1] != 40 {
		t.Errorf("RatesPerLevel = %v, want the levels' order [100 40]", got)
	}
	if got := (Config{Concurrency: levels}).RatesPerLevel(); got != nil {
		t.Errorf("closed loop RatesPerLevel = %v, want nil", got)
	}
}

func TestRateHeld(t *testing.T) {
	for _, tc := range []struct {
		target, achieved float64
		late, samples    int
		want             bool
	}{
		{target: 0, achieved: 3, late: 0, samples: 10, want: true},     // closed loop
		{target: 40, achieved: 40, late: 5, samples: 500, want: true},  // 1 % late
		{target: 40, achieved: 40, late: 6, samples: 500, want: false}, // just over 1 %
		{target: 40, achieved: 38, late: 0, samples: 500, want: true},  // 95 %
		{target: 40, achieved: 37.9, late: 0, samples: 500, want: false},
	} {
		if got := rateHeld(tc.target, tc.achieved, tc.late, tc.samples); got != tc.want {
			t.Errorf("rateHeld(%v, %v, %d, %d) = %v, want %v", tc.target, tc.achieved, tc.late, tc.samples, got, tc.want)
		}
	}
}

func TestWriteStatsRoundTripsThroughJSON(t *testing.T) {
	ws := NewWriteStats(PhaseResult{
		Requests:   []time.Duration{2 * time.Millisecond, 4 * time.Millisecond, 6 * time.Millisecond},
		Duration:   time.Second,
		SendSpan:   time.Second,
		TargetRate: 2,
	})
	data, err := json.Marshal(ws)
	if err != nil {
		t.Fatal(err)
	}
	var back WriteStats
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back.P50 != 4*time.Millisecond || back.Samples != 3 || math.Abs(back.AchievedRate-2) > 1e-9 || !back.RateHeld {
		t.Errorf("round trip = %+v from %s", back, data)
	}
}

// A workload that does not time its writes leaves the cell's JSON as it was:
// no "write" key, so result files of every other workload keep their shape.
func TestCellResultWithoutWritesHasNoWriteKey(t *testing.T) {
	if NewWriteStats(PhaseResult{Duration: time.Second}) != nil {
		t.Fatal("NewWriteStats returned stats for a phase without timed writes")
	}
	data, err := json.Marshal(CellResult{Concurrency: 1})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"write"`) {
		t.Errorf("cell without timed writes carries a write key: %s", data)
	}
	data, err = json.Marshal(Result{Config: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), `"rates"`) {
		t.Errorf("closed-loop result carries a rates key: %s", data)
	}
}

// Two runs under one label at different rates are two loads, so they must be
// two aggregates; runs at the same rate fold into one.
func TestAggregateLatencyKeysOnTheRate(t *testing.T) {
	mk := func(rates []float64) Result {
		r := run("postgres-kafka-pcn", 1, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond})
		r.Rates = rates
		return r
	}
	aggs := AggregateLatency([]Result{mk(nil), mk([]float64{40}), mk([]float64{40}), mk([]float64{80})})
	if len(aggs) != 3 {
		t.Fatalf("got %d aggregates, want 3 (closed loop, 40/s, 80/s)", len(aggs))
	}
	repeats := map[string]int{}
	for _, a := range aggs {
		repeats[renderRates(a.Rates)] = a.Repeats
	}
	if repeats["40"] != 2 || repeats[""] != 1 || repeats["80"] != 1 {
		t.Errorf("repeats per rate = %v, want 40:2, closed:1, 80:1", repeats)
	}
}

// The client write time folds per level. A gate that missed its rate gets its
// own note naming its rate, and does not raise the warning about the
// comparison, which counts the measured cells only.
func TestAggregateLatencyFoldsWritesAndCountsMissedRates(t *testing.T) {
	ws := func(p50 time.Duration, held bool) *WriteStats {
		return &WriteStats{Samples: 100, P50: p50, P95: 2 * p50, P99: 3 * p50, TargetRate: 40, AchievedRate: 40, RateHeld: held}
	}
	var results []Result
	for i, p50 := range []time.Duration{6 * time.Millisecond, 8 * time.Millisecond, 7 * time.Millisecond} {
		r := run("postgres-kafka-outbox-pcn", 1, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond})
		r.Backend, r.Rates = BackendPostgres, []float64{40}
		r.Cells[0].Write = ws(p50, true)
		r.Gate.Write = ws(p50, i != 1) // the second repeat's gate fell behind
		results = append(results, r)
	}
	agg := AggregateLatency(results)[0]
	if len(agg.Writes) != 1 || agg.Writes[0].P50.Median != 7*time.Millisecond || agg.Writes[0].Repeats != 3 {
		t.Fatalf("writes = %+v, want one level with p50 median 7ms over 3 repeats", agg.Writes)
	}
	// The one miss is the second repeat's gate, not a measured cell.
	if agg.RateNotHeld != 0 || agg.GateRateNotHeld != 1 || agg.GateRate != 40 {
		t.Errorf("RateNotHeld = %d, GateRateNotHeld = %d at %v/s, want 0, 1 at 40/s",
			agg.RateNotHeld, agg.GateRateNotHeld, agg.GateRate)
	}
	report := RenderLatencyReport(results, LatencyConstants{})
	for _, want := range []string{"### Client write time", "| 1 | 3 | 300 | 40/s | 40.0/s | 0 | 7.0",
		"The sanity gate missed its write rate of 40 writes/s in 1 repeat(s)",
		"Fixed write rate per concurrency level: 40 writes/s"} {
		if !strings.Contains(report, want) {
			t.Errorf("report misses %q:\n%s", want, report)
		}
	}
	if strings.Contains(report, "missed their write rate") {
		t.Errorf("a missed gate raised the warning about the comparison:\n%s", report)
	}

	// A measured cell that misses its rate raises that warning.
	results[0].Cells[0].Write = ws(6*time.Millisecond, false)
	if agg := AggregateLatency(results)[0]; agg.RateNotHeld != 1 {
		t.Errorf("RateNotHeld = %d with one cell off its rate, want 1", agg.RateNotHeld)
	}
	if report := RenderLatencyReport(results, LatencyConstants{}); !strings.Contains(report, "1 cell(s) missed their write rate") {
		t.Errorf("report misses the warning for a measured cell:\n%s", report)
	}
}

// With BaSyx Go's outbox as a second arm, the PostgreSQL aggregate is not
// "one arm only".
func TestRenderLatencyReportNamesNoSingleArmWithTheOutbox(t *testing.T) {
	r := run("postgres-kafka-outbox-pcn", 1, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond})
	r.Backend = BackendPostgres
	r.Cells[0].Arms = append(r.Cells[0].Arms, ArmResult{Arm: ArmBasyxOutbox, Latency: Latency{Samples: 100, P50: 100 * time.Millisecond}})
	if report := RenderLatencyReport([]Result{r}, LatencyConstants{}); strings.Contains(report, "One arm only") {
		t.Errorf("report calls an aggregate with the outbox arm single-armed:\n%s", report)
	}
	alone := run("postgres-kafka-pcn", 1, true, map[Arm]time.Duration{ArmAdapter: 10 * time.Millisecond})
	alone.Backend = BackendPostgres
	if report := RenderLatencyReport([]Result{alone}, LatencyConstants{}); !strings.Contains(report, "One arm only") {
		t.Error("the adapter-only PostgreSQL aggregate lost its one-arm note")
	}
}
