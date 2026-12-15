//go:build integration

package ordering

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/evaluation/matrix"
)

// TestOrderingRun drives the ordering measurement against a RUNNING compose
// stack (bring-up per ../compose/README.md — the harness does not orchestrate
// compose). Run explicitly, e.g.:
//
//	cd evaluation && ORDERING_CONFIG=mongo-kafka \
//	  go test ./ordering/ -tags=integration -v -timeout 0
//
// Both arms are measured in the same run: BaSyx Java's own repository feature
// publishes in-band to one topic while the adapter publishes from the change
// stream to another, driven by one load and scored against one ground truth.
// Measuring them together is what removes run-to-run variance from the
// comparison — the difference that remains is the mechanism.
func TestOrderingRun(t *testing.T) {
	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if cfg.ConfigLabel == "" {
		t.Skip("ORDERING_CONFIG unset — set it to the run label (e.g. mongo-kafka) to measure a running stack")
	}
	ctx := context.Background()

	api := matrix.NewBasyxAPI(cfg.BasyxURL)
	submodelID, err := resolveSubmodelID(cfg, api)
	if err != nil {
		t.Fatalf("resolve probe submodel: %v", err)
	}
	cfg.SubmodelID = submodelID
	// The workload prepares what it writes to and may move the probe while doing
	// it — the rename workload nests it inside a collection, the delete workload
	// puts it in a submodel of its own — so this must happen before the topic is
	// derived and before the ground truth resolves the probe. Both are named
	// after cfg.SubmodelID / cfg.ElementPath.
	workload, err := NewWorkload(cfg.Workload, api, &cfg)
	if err != nil {
		t.Fatalf("prepare workload: %v", err)
	}
	t.Logf("workload: %s", workload.Name())
	// Only now can the BaSyx topic be named: the MQTT feature publishes one
	// topic per element, so the topic contains the submodel that was just
	// discovered. On PostgreSQL and on NATS there is no BaSyx arm at all, so
	// there is no topic to derive and nothing to collide with.
	if cfg.HasBasyxArm() {
		if err := cfg.ResolveBasyxTopic(); err != nil {
			t.Fatalf("resolve BaSyx topic: %v", err)
		}
	}
	// The bridge only routes elements a BasicEventElement observes; the
	// synthetic dataset seeds none, so one is created here, after the
	// workload has settled on its final probe location (some workloads move
	// it during Prepare) and before the recorders start. The bridge's index
	// maintainer picks it up via its own live change-stream, same as any
	// other submodel mutation — no separate scan step is needed.
	if cfg.IncludeBridge {
		if err := ensureProbeBEE(api, cfg); err != nil {
			t.Fatalf("create bridge BasicEventElement: %v", err)
		}
	}
	t.Logf("backend: %s, arms: %v", cfg.Backend, cfg.Arms())
	t.Logf("probe element: %s / %s", cfg.SubmodelID, cfg.ElementPath)
	if cfg.HasBasyxArm() {
		t.Logf("topics: basyx=%s adapter=%s", cfg.BasyxTopic, cfg.AdapterTopic)
	} else {
		t.Logf("topics: adapter=%s", cfg.AdapterTopic)
	}
	if cfg.IncludeOutbox {
		t.Logf("topics: basyx-outbox=%s", cfg.OutboxTopic)
	}

	// The ground truth first: its stream must be open before any load runs, or
	// commits would be missing from the yardstick rather than from an arm.
	truth := startTruth(t, ctx, cfg)

	arms := startRecorders(t, ctx, cfg)

	// The span collectors read each pipeline arm's own timing lines from its
	// container log; each cell is attributed only the spans its commits
	// produced. Started here, before the gate, so the gate's spans are its
	// own and the pre-gate drain does not bleed into the first cell.
	spans := map[Arm]*SpanCollector{ArmAdapter: NewSpanCollector(cfg.AdapterContainer)}
	if cfg.IncludeBridge {
		spans[ArmBridge] = NewSpanCollector(cfg.BridgeContainer)
	}

	result := Result{
		Config:      cfg.ConfigLabel,
		Timestamp:   time.Now(),
		Transport:   cfg.Transport,
		Backend:     cfg.Backend,
		Workload:    workload.Name(),
		SubmodelID:  cfg.SubmodelID,
		ElementPath: cfg.ElementPath,
		// The dataset size the run was seeded at, so the aggregated report can
		// lay the size sweep out. Zero for runs that do not state one.
		SubmodelBytes: cfg.SubmodelBytes,
		// Which stack start the run was measured on, so the aggregate can
		// count starts rather than repeats.
		StackStart: cfg.StackStart,
		// The fixed write rates, so the aggregate never folds a closed-loop
		// run and a fixed-rate run into one distribution.
		Rates: cfg.RatesPerLevel(),
	}
	cursor := newCursor(truth, arms, spans)
	// On MQTT, BaSyx' publishes that fail after the commit are only logged.
	// Counting them per cell splits the BaSyx arm's missing events into
	// rejected publishes and read-back loss (see RejectCounter).
	if cfg.Transport == TransportMQTT && cfg.Backend != BackendPostgres {
		cursor.rejects = NewRejectCounter(cfg.BasyxContainer)
	}

	// Drain stragglers from the probe preparation: the probe element was
	// created and reset before the ground truth and the recorders started,
	// but the adapter publishes out of band — any non-trivial per-event
	// latency lets its events for those pre-measurement commits land after
	// the recorders' end-offset seek, where they would score as "unexpected"
	// in the gate although they belong to the setup. Wait for the streams to
	// go quiet and discard whatever arrived, so the gate scores only its own
	// writes. The quiet window also separates this run from a killed previous
	// one: a straggler from an earlier run that arrives inside the window is
	// discarded here rather than scored, so a dirty broker must be ruled out
	// by the between-run teardown, not by this drain.
	waitQuiet(t, cfg, cursor)
	strayTruth, strayArms := cursor.take()
	strayEvents := 0
	for _, delta := range strayArms {
		strayEvents += len(delta)
	}
	// Every pipeline arm's span log also covers the probe preparation: each
	// collector starts at its container's log beginning, so its first read
	// would return those spans and score them as gate orphans. Discard them
	// here, on the same drain the truth and arms get.
	cursor.drainSpans(t)
	cursor.drainRejects(t)
	// The attributed arms see the drain too: a value a drained event already
	// carried must not be credited to the gate as a new delivery.
	for i, a := range cursor.arms {
		if a.attributor == nil {
			continue
		}
		if _, err := a.attributor.Attribute(strayArms[i]); err != nil {
			t.Fatalf("attribute pre-gate %s events: %v", a.arm, err)
		}
	}
	if len(strayTruth) > 0 || strayEvents > 0 {
		t.Logf("drained %d pre-measurement truth commits and %d arm events before the gate",
			len(strayTruth), strayEvents)
	}

	// The sanity gate. With a single session there is no race to lose, so
	// every counter in every arm must be zero. If it is not, the harness is
	// measuring itself and no number from the sweep would mean anything —
	// which is why this runs before the sweep and aborts it.
	result.Gate = runCell(t, cfg, workload, cursor, 1, cfg.GateOps, CellGate)
	logCell(t, "gate", result.Gate)
	assertCellSound(t, result.Gate, cursor)
	for _, arm := range result.Gate.Arms {
		if !arm.GateClean() && arm.Attribution != nil {
			// An attributed arm's gate also turns on its per-submodel order,
			// which Defects does not show.
			t.Logf("gate: arm %q attribution %+v", arm.Arm, *arm.Attribution)
		}
		if !arm.GateClean() {
			// Two readings, and they are not equally likely for the two arms.
			// For the in-request publisher there is genuinely no race at one
			// session, so anything non-zero is a harness fault. For the CDC
			// arm the per-commit fidelity rests on the recorded post-image
			// (fullDocument=whenAvailable over enabled pre/post-images). Two
			// ways that can still fail at one session: pre/post-images are not
			// enabled on the collection — the adapter then keeps the
			// fetch-time UpdateLookup, which resolves when it gets to the
			// event, after the next commit even under sequential writes — or a
			// recorded image is missing, which drops the event and scores as
			// loss. Either way the sweep is not interpretable until it is
			// settled, so the run stops here and says which arm it was.
			t.Fatalf("sanity gate failed: arm %q reported %+v at concurrency 1. "+
				"For %q this is a harness fault; for %q it may instead be the fetch-time "+
				"UpdateLookup fallback (pre/post-images not enabled) resolving past the commit, "+
				"or a missing recorded image dropping events (see doc.go). "+
				"Settle which before reading any sweep number",
				arm.Arm, arm.Defects, ArmBasyx, ArmAdapter)
		}
	}
	t.Logf("sanity gate passed: %v clean at concurrency 1", cfg.Arms())

	// The last sweep cell is the only place the delete workload may destroy
	// what it writes to; every earlier cell must leave it in place, or its
	// PATCHes would fail after the first delete. The rename workload fires its
	// single rename in the first sweep cell, after the pure gate.
	for i, n := range cfg.Concurrency {
		kind := CellSweep
		if i == len(cfg.Concurrency)-1 {
			kind = CellSweepLast
		}
		cell := runCell(t, cfg, workload, cursor, n, cfg.Ops, kind)
		logCell(t, fmt.Sprintf("N=%d", n), cell)
		assertCellSound(t, cell, cursor)
		result.Cells = append(result.Cells, cell)
	}

	path, err := WriteResult(cfg.OutDir, result)
	if err != nil {
		t.Fatalf("write result: %v", err)
	}
	t.Logf("result written: %s", path)

	reportPath := filepath.Join(cfg.OutDir, "README.md")
	results, err := LoadResults(cfg.OutDir)
	if err != nil {
		t.Fatalf("load results for the report: %v", err)
	}
	if err := os.WriteFile(reportPath, []byte(RenderReport(results)), 0o644); err != nil {
		t.Fatalf("write report: %v", err)
	}
	t.Logf("report written: %s", reportPath)
}

// startTruth opens the ground-truth reader for the configured backend and
// registers its teardown.
//
// Which reader it is follows from the backend and is never a separate choice:
// MongoDB's change stream on the submodel collection, PostgreSQL's own
// replication slot on property_element. Both hold the same property — one entry
// per commit, in log order, timestamped on arrival here — which is what lets
// everything downstream work against TruthReader alone.
func startTruth(t *testing.T, ctx context.Context, cfg Config) TruthReader {
	t.Helper()
	if cfg.Backend == BackendPostgres {
		truth, err := NewPostgresTruth(ctx, PostgresTruthConfig{
			ReplURI:     cfg.PGReplURI,
			QueryURI:    cfg.PGQueryURI,
			SubmodelID:  cfg.SubmodelID,
			ElementPath: cfg.ElementPath,
			// The PCN workload inserts a new record per op, so its truth is
			// the INSERT of each record's leaf across all PCN submodels.
			RecordInserts: cfg.Workload == WorkloadPCN,
			SubmodelIDs:   cfg.SubmodelIDs,
		})
		if err != nil {
			t.Fatalf("connect PostgreSQL ground truth: %v", err)
		}
		t.Cleanup(func() {
			if cerr := truth.Close(context.Background()); cerr != nil {
				t.Logf("close ground truth: %v", cerr)
			}
		})
		if err := truth.Start(ctx); err != nil {
			t.Fatalf("start PostgreSQL ground truth: %v", err)
		}
		return truth
	}

	truth, err := NewTruth(ctx, cfg)
	if err != nil {
		t.Fatalf("connect MongoDB ground truth: %v", err)
	}
	t.Cleanup(func() {
		if cerr := truth.Close(context.Background()); cerr != nil {
			t.Logf("close ground truth: %v", cerr)
		}
	})
	if err := truth.Start(ctx); err != nil {
		t.Fatalf("start MongoDB ground truth: %v", err)
	}
	return truth
}

// armRecorder pairs a recorder with the schema its topic carries. The two arms
// publish different formats, so the reader cannot be shared.
//
// attributor is set for the arms whose events are not one-message-one-value
// (see AttributionModeFor) and nil for every other arm, which keeps the
// classic scoring path.
type armRecorder struct {
	arm        Arm
	schema     Schema
	recorder   Recorder
	attributor *Attributor
}

// startRecorders opens one recorder per arm the backend has.
//
// On PostgreSQL that is the adapter alone: BaSyx Go ships no in-request
// publisher. On NATS likewise: BaSyx Java ships no NATS publisher. Starting a BaSyx recorder there anyway would subscribe to a topic
// nothing publishes to, and the soundness check would abort the run for total
// silence on an arm that does not exist.
func startRecorders(t *testing.T, ctx context.Context, cfg Config) []armRecorder {
	t.Helper()
	byArm := map[Arm]struct {
		schema Schema
		topic  string
	}{
		ArmBasyx:   {BasyxSchema(cfg.Transport), cfg.BasyxTopic},
		ArmAdapter: {SchemaIDTA, cfg.AdapterTopic},
		// The bridge publishes the same IDTAEventPayload wire format as the
		// adapter: its provisioningPublisher wrapper (cmd/bridge) only
		// creates a routed topic before the first publish and leaves the
		// payload alone, so no new extraction logic is needed here.
		ArmBridge: {SchemaIDTA, cfg.BridgeTopic},
		// BaSyx Go's outbox publishes structured CloudEvents; only its PCNs
		// carry a record's value.
		ArmBasyxOutbox: {SchemaGoCloudEvents, cfg.OutboxTopic},
	}
	type armSpec struct {
		arm    Arm
		schema Schema
		topic  string
	}
	var specs []armSpec
	for _, arm := range cfg.Arms() {
		s := byArm[arm]
		specs = append(specs, armSpec{arm: arm, schema: s.schema, topic: s.topic})
	}
	arms := make([]armRecorder, 0, len(specs))
	for _, spec := range specs {
		rec, err := NewRecorder(cfg, spec.topic)
		if err != nil {
			t.Fatalf("build %s recorder: %v", spec.arm, err)
		}
		if err := rec.Start(ctx); err != nil {
			t.Fatalf("start %s recorder on %s: %v", spec.arm, spec.topic, err)
		}
		t.Cleanup(func() {
			if cerr := rec.Close(); cerr != nil {
				t.Logf("close %s recorder: %v", spec.arm, cerr)
			}
		})
		ar := armRecorder{arm: spec.arm, schema: spec.schema, recorder: rec}
		if mode := AttributionModeFor(spec.arm, cfg.Workload); mode != "" {
			if ar.attributor, err = NewAttributor(spec.schema, cfg.ElementPath, mode, cfg.SubmodelIDs); err != nil {
				t.Fatalf("build %s attributor: %v", spec.arm, err)
			}
		}
		arms = append(arms, ar)
	}
	return arms
}

// cursor remembers how much of each sequence previous cells already consumed,
// so a cell is scored on its own delta rather than on the whole run.
type cursor struct {
	truth TruthReader
	arms  []armRecorder
	// spans reads each pipeline arm's (adapter, bridge) timing lines
	// incrementally, keyed by arm, so a cell is attributed only the spans its
	// own commits produced. ArmBasyx has no entry — it emits no spans.
	spans map[Arm]*SpanCollector
	// rejects counts BaSyx' logged publish failures per cell on MQTT runs;
	// nil where there is no BaSyx MQTT arm.
	rejects *RejectCounter
	// consumed[i] is how many messages of arm i earlier cells accounted for;
	// truthConsumed is the same for the commit sequence.
	consumed      []int
	truthConsumed int
}

func newCursor(truth TruthReader, arms []armRecorder, spans map[Arm]*SpanCollector) *cursor {
	return &cursor{truth: truth, arms: arms, spans: spans, consumed: make([]int, len(arms))}
}

// drainSpans reads and discards every pipeline arm's pending spans, e.g. to
// keep probe-preparation spans out of the gate's first read.
func (c *cursor) drainSpans(t *testing.T) {
	t.Helper()
	for arm, sc := range c.spans {
		if _, err := sc.New(); err != nil {
			t.Logf("draining pre-gate %s spans: %v", arm, err)
		}
	}
}

// drainRejects discards the publish failures BaSyx logged before the gate.
func (c *cursor) drainRejects(t *testing.T) {
	t.Helper()
	if c.rejects == nil {
		return
	}
	if n, err := c.rejects.New(); err != nil {
		t.Logf("draining pre-gate BaSyx publish failures: %v", err)
	} else if n > 0 {
		t.Logf("discarded %d BaSyx publish failures logged before the gate", n)
	}
}

// take returns everything recorded since the previous call and advances.
//
// It hands back the timestamped entries rather than bare values: a cell's
// latency is measured on the same delta its defects are, and re-deriving the
// timestamps from a second read of the readers would let a message that arrived
// in between belong to one measurement and not the other.
func (c *cursor) take() (truthDelta []TruthEntry, armDeltas [][]RecordedMessage) {
	all := c.truth.Entries()
	truthDelta = all[c.truthConsumed:]
	c.truthConsumed = len(all)

	armDeltas = make([][]RecordedMessage, len(c.arms))
	for i, a := range c.arms {
		msgs := a.recorder.Messages()
		armDeltas[i] = msgs[c.consumed[i]:]
		c.consumed[i] = len(msgs)
	}
	return truthDelta, armDeltas
}

// runCell drives one concurrency level and scores both arms on it.
//
// kind tells the workload what role the cell plays (gate, ordinary sweep, or
// the run's last sweep cell). It is propagated before Run so the workload can
// place its single-shot or destructive step correctly.
func runCell(t *testing.T, cfg Config, workload Workload, cur *cursor, concurrency, ops int, kind CellKind) CellResult {
	t.Helper()

	if ca, ok := workload.(CellAware); ok {
		ca.SetCell(kind)
	}

	phase, err := workload.Run(concurrency, ops)
	if err != nil {
		t.Fatalf("write phase N=%d: %v", concurrency, err)
	}
	// Everything the load produced must have arrived before the cell is
	// scored: an event still in flight would be counted as loss.
	waitQuiet(t, cfg, cur)

	truthDelta, armDeltas := cur.take()
	domain := NewDomain(phase.Issued)
	own, foreign := SplitTruthEntries(truthDelta, domain)
	ownValues := truthValues(own)

	// Each pipeline arm's timing lines for this cell, joined to its own
	// commits. A collection failure is recorded, not fatal: it leaves the
	// decomposition unavailable, but the arm's delivery verdict (defects,
	// latency) stands.
	newSpansByArm := make(map[Arm][]spanLog, len(cur.spans))
	spanErrByArm := make(map[Arm]error, len(cur.spans))
	for arm, sc := range cur.spans {
		spans, err := sc.New()
		newSpansByArm[arm] = spans
		spanErrByArm[arm] = err
		if err != nil {
			t.Logf("N=%d: %s span stream unavailable: %v", concurrency, arm, err)
		}
	}

	// BaSyx' rejected publishes for this cell, read after the streams went
	// quiet so every failure of the cell's writes is already logged. A read
	// failure is recorded on the arm, not fatal, like the span stream.
	rejected, rejectErr := -1, error(nil)
	if cur.rejects != nil {
		if rejected, rejectErr = cur.rejects.New(); rejectErr != nil {
			t.Logf("N=%d: BaSyx publish failures unavailable: %v", concurrency, rejectErr)
		}
	}

	cell := CellResult{
		Concurrency:    concurrency,
		Ops:            len(phase.Issued),
		TruthEvents:    len(own),
		ForeignCommits: foreign,
		Duration:       phase.Duration,
		ReaderLag:      MeasureReaderLag(own),
		Write:          NewWriteStats(phase),
	}
	for i, a := range cur.arms {
		if a.attributor != nil {
			a.attributor.Issue(phase.Issued)
			delta, err := a.attributor.Attribute(armDeltas[i])
			if err != nil {
				t.Fatalf("arm %s N=%d: %v", a.arm, concurrency, err)
			}
			defects, latency, stats := a.attributor.Score(own, domain, delta)
			cell.Arms = append(cell.Arms, ArmResult{
				Arm:         a.arm,
				Topic:       a.recorder.Topic(),
				Schema:      a.schema,
				Skipped:     delta.Skipped,
				Defects:     defects,
				Latency:     latency,
				Attribution: &stats,
			})
			// Pipeline arms on the pcn workload keep their span
			// decomposition: the spans join on the commits, not on how the
			// events were attributed.
			attachSpans(t, concurrency, cur, &cell.Arms[len(cell.Arms)-1], own, newSpansByArm, spanErrByArm)
			continue
		}
		values, skipped, err := ExtractSequence(a.schema, cfg.ElementPath, messageData(armDeltas[i]))
		if err != nil {
			t.Fatalf("arm %s N=%d: %v", a.arm, concurrency, err)
		}
		latency, addressing, err := MeasureLatency(own, a.schema, cfg.ElementPath, armDeltas[i])
		if err != nil {
			t.Fatalf("arm %s N=%d latency: %v", a.arm, concurrency, err)
		}
		arm := ArmResult{
			Arm:     a.arm,
			Topic:   a.recorder.Topic(),
			Schema:  a.schema,
			Skipped: skipped,
			Defects: Analyze(ownValues, values).withAddressing(addressing),
			Latency: latency,
		}
		if a.arm == ArmBasyx && cur.rejects != nil {
			if rejectErr != nil {
				arm.RejectedErr = rejectErr.Error()
			} else {
				n := rejected
				arm.RejectedPublishes = &n
			}
		}
		attachSpans(t, concurrency, cur, &arm, own, newSpansByArm, spanErrByArm)
		cell.Arms = append(cell.Arms, arm)
	}
	return cell
}

// attachSpans sets a pipeline arm's span decomposition for the cell, joined to
// the cell's own commits, and logs the join's health. Non-pipeline arms are
// left alone.
func attachSpans(t *testing.T, concurrency int, cur *cursor, arm *ArmResult, own []TruthEntry,
	newSpansByArm map[Arm][]spanLog, spanErrByArm map[Arm]error) {
	t.Helper()
	if !isPipelineArm(arm.Arm) {
		return
	}
	if spanErr := spanErrByArm[arm.Arm]; spanErr != nil {
		arm.Spans = &SpanStats{Collected: false, Err: spanErr.Error(), Phases: map[Phase]PhaseStats{}}
	} else {
		stats := DecomposeSpansDropped(own, newSpansByArm[arm.Arm], cur.spans[arm.Arm].Dropped())
		arm.Spans = &stats
	}
	reportSpanCoverage(t, concurrency, arm.Arm, arm.Spans)
}

// reportSpanCoverage logs the join's health on the same line the delivery
// verdicts are logged on, so a decomposition the join silently emptied is not
// read as an empty pipeline.
func reportSpanCoverage(t *testing.T, concurrency int, arm Arm, stats *SpanStats) {
	t.Helper()
	if stats == nil || !stats.Collected {
		reason := ""
		if stats != nil {
			reason = stats.Err
		}
		t.Logf("%-6s N=%-3d %s span decomposition unavailable: %s", "spans", concurrency, arm, reason)
		return
	}
	t.Logf("%-6s N=%-3d %s span commits=%d unmatched=%d orphans=%d duplicates=%d",
		"spans", concurrency, arm, stats.Commits, stats.UnmatchedCommits, stats.OrphanSpans, stats.DuplicateCommits)
}

// waitQuiet blocks until neither the ground truth nor any arm has seen a new
// entry for cfg.Settle, giving the brokers time to drain. Without it a slow
// publisher's events would be scored as loss.
func waitQuiet(t *testing.T, cfg Config, cur *cursor) {
	t.Helper()
	const maxWait = 10 * time.Minute
	deadline := time.Now().Add(maxWait)
	last := -1
	quietSince := time.Now()
	for {
		total := len(cur.truth.Entries())
		for _, a := range cur.arms {
			total += len(a.recorder.Messages())
		}
		if total != last {
			last = total
			quietSince = time.Now()
		}
		if time.Since(quietSince) >= cfg.Settle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("streams never went quiet within %v (last count %d)", maxWait, total)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// assertCellSound fails the run on conditions that void the numbers rather
// than being a finding.
//
// Every check here separates a broken measurement from a publisher defect,
// because the two look alike in the output: a recorder that died reports the
// same near-total loss that a catastrophically broken publisher would. Silence
// on any of these would turn a harness failure into a reported result.
func assertCellSound(t *testing.T, cell CellResult, cur *cursor) {
	t.Helper()
	if err := cur.truth.Err(); err != nil {
		t.Fatalf("N=%d: the ground-truth reader failed — the run has no yardstick: %v",
			cell.Concurrency, err)
	}
	for _, a := range cur.arms {
		if err := a.recorder.Err(); err != nil {
			t.Fatalf("N=%d: the %s recorder failed — its events were not observed, they were not lost: %v",
				cell.Concurrency, a.arm, err)
		}
	}
	if cell.ForeignCommits > 0 {
		t.Fatalf("N=%d: %d commits on the probe element came from outside this run — "+
			"the measurement is not isolated", cell.Concurrency, cell.ForeignCommits)
	}
	if cell.TruthEvents == 0 {
		t.Fatalf("N=%d: the ground truth recorded no commit for the probe element — "+
			"check ORDERING_MONGO_DB/ORDERING_MONGO_COLLECTION on MongoDB, or that "+
			"ORDERING_PG_QUERY_URI/ORDERING_PG_REPL_URI point at the database BaSyx writes to",
			cell.Concurrency)
	}
	for _, arm := range cell.Arms {
		// Total silence from an arm is a wiring failure, not a finding: the
		// wrong topic, or a payload shape the extractor does not recognise —
		// the two arms carry different formats, and on MQTT the topic is
		// derived rather than fixed. Scored, it would read as a publisher that
		// lost every single event.
		if arm.Defects.ObservedEvents == 0 {
			t.Fatalf("N=%d: arm %q scored no event at all on %q (%d messages skipped as not about the probe "+
				"element) — wrong topic or an unrecognised payload shape, not a publisher defect",
				cell.Concurrency, arm.Arm, arm.Topic, arm.Skipped)
		}
		if arm.Defects.Unexpected > 0 {
			t.Fatalf("N=%d: arm %q carried %d events with values this run never committed — "+
				"a foreign publisher or a topic still holding an earlier run's messages",
				cell.Concurrency, arm.Arm, arm.Defects.Unexpected)
		}
	}
}

func logCell(t *testing.T, label string, cell CellResult) {
	t.Helper()
	if w := cell.Write; w != nil {
		verdict := "rate held"
		if !w.RateHeld {
			verdict = "RATE NOT HELD: the cell ran at another rate than its label states"
		}
		t.Logf("%-6s N=%-3d write    posts=%d p50=%.1f ms p95=%.1f ms p99=%.1f ms target=%.1f/s achieved=%.1f/s late=%d (%s)",
			label, cell.Concurrency, w.Samples, w.P50Ms, w.P95Ms, w.P99Ms, w.TargetRate, w.AchievedRate, w.Late, verdict)
	}
	for _, arm := range cell.Arms {
		d := arm.Defects
		t.Logf("%-6s N=%-3d %-8s commits=%-5d events=%-5d inversions=%d/%d (%.4f%%) lost=%d stale=%d unexpected=%d skipped=%d",
			label, cell.Concurrency, arm.Arm, cell.TruthEvents, d.ObservedEvents,
			d.InvertedPairs, d.ComparablePairs, d.InversionRate*100, d.Lost, d.Stale, d.Unexpected, arm.Skipped)
		// Separate line, and the unverifiable count is on it: an arm reporting
		// "misaddressed=0" out of nothing checked has not passed the address
		// comparison, it has not had one.
		if arm.RejectedPublishes != nil {
			r := *arm.RejectedPublishes
			verdict := "consistent"
			if !rejectConsistent(cell.TruthEvents, d.ObservedEvents, r) {
				verdict = "INCONSISTENT: events+rejected != commits, something besides the publisher dropped messages"
			}
			t.Logf("%-6s N=%-3d %-8s rejected publishes=%d (%s)", label, cell.Concurrency, arm.Arm, r, verdict)
		}
		if at := arm.Attribution; at != nil {
			t.Logf("%-6s N=%-3d %-8s attribution mode=%s events=%d redundant=%d coalesced=%d carried_over=%d foreign=%d "+
				"per-submodel inversions=%d/%d over %d submodels gate=%v",
				label, cell.Concurrency, arm.Arm, at.Mode, at.Carriers, at.Redundant, at.Coalesced, at.CarriedOver,
				at.ForeignSubmodel, at.SubmodelInvertedPairs, at.SubmodelComparablePairs, at.Submodels, arm.GateClean())
		}
		t.Logf("%-6s N=%-3d %-8s addressing misaddressed=%-5d checked=%-5d unverifiable=%d",
			label, cell.Concurrency, arm.Arm, d.Misaddressed, d.AddressChecked, d.AddressUnverifiable)
		l := arm.Latency
		t.Logf("%-6s N=%-3d %-8s latency n=%-5d p50=%s p95=%s p99=%s min=%s max=%s negative=%d unmatched=%d readerlag_p50=%s",
			label, cell.Concurrency, arm.Arm, l.Samples,
			ms(l.P50), ms(l.P95), ms(l.P99), ms(l.Min), ms(l.Max),
			l.Negative, l.Unmatched, readerLagCell(cell.ReaderLag))
	}
}

// resolveSubmodelID returns the configured probe submodel, or the first one the
// repository lists.
//
// Discovery is a convenience for the small seed. At evaluation scale it is not
// usable — BaSyx Java materialises the whole collection to serve GET /submodels
// (see writepath.LoadTargets) — so a large dataset must set
// ORDERING_SUBMODEL_ID.
func resolveSubmodelID(cfg Config, api *matrix.BasyxAPI) (string, error) {
	if cfg.SubmodelID != "" {
		return cfg.SubmodelID, nil
	}
	page, _, err := api.ListSubmodels(1, "")
	if err != nil {
		return "", fmt.Errorf("list submodels (set ORDERING_SUBMODEL_ID to skip discovery): %w", err)
	}
	if len(page) == 0 {
		return "", fmt.Errorf("the repository holds no submodels")
	}
	id, _ := page[0]["id"].(string)
	if id == "" {
		return "", fmt.Errorf("the first submodel has no id")
	}
	return id, nil
}
