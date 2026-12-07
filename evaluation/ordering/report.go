package ordering

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Arm names one of the two publishers under comparison.
type Arm string

const (
	// ArmBasyx is BaSyx Java's repository feature: it writes the element, reads
	// it back, and publishes what it read — all inside the request, with no
	// transaction spanning write and publish.
	ArmBasyx Arm = "basyx"
	// ArmAdapter is this project's CDC adapter, publishing from the change
	// stream out of band.
	ArmAdapter Arm = "adapter"
	// ArmBridge is cmd/bridge, the BasicEventElement-driven router: the same
	// CDC pipeline as ArmAdapter, plus BasicEventElement lookup/routing and
	// the RoutedConfirmer/delete-barrier synchronization. Only
	// present when Config.IncludeBridge is set — see there.
	ArmBridge Arm = "bridge"
	// ArmBasyxOutbox is BaSyx Go's own event outbox: the PCN it writes into
	// event_outbox inside the write transaction, delivered to Kafka by its
	// polling workers. Not ArmBasyx — that is BaSyx Java's in-request
	// publisher, with another format and another delivery mechanism. Only
	// present when Config.IncludeOutbox is set, on the pcn workload.
	ArmBasyxOutbox Arm = "basyx-outbox"
)

// isPipelineArm reports whether arm runs the CDC pipeline whose span timing
// (receive/reconstruct/handoff/publish/store) is decomposable — true for the
// adapter and the bridge, false for ArmBasyx (BaSyx' in-request publisher,
// which emits no such spans).
func isPipelineArm(arm Arm) bool {
	return arm == ArmAdapter || arm == ArmBridge
}

// pipelineArmLabel names a pipeline arm for span-decomposition report
// headings ("Adapter pipeline decomposition...", "Bridge pipeline
// decomposition...") — callers must check isPipelineArm first; a non-pipeline
// arm returns its bare Arm string, which is not meant to render anywhere.
func pipelineArmLabel(arm Arm) string {
	if arm == ArmBridge {
		return "Bridge"
	}
	return "Adapter"
}

// Clean reports whether no defect of any class was counted. It is the sanity
// gate's criterion: without concurrency there is no race to lose, so any
// non-zero counter at one session means the harness is measuring itself.
func (d Defects) Clean() bool {
	return d.InvertedPairs == 0 && d.Lost == 0 && d.Stale == 0 && d.Unexpected == 0 &&
		d.Misaddressed == 0
}

// GateClean is the sanity gate's criterion for this arm.
//
// For every arm but the outbox it is Defects.Clean(). BaSyx Go's outbox orders
// per ordering key — one per submodel — and its workers claim the heads of
// different keys concurrently, so events of two submodels can swap even at one
// session: a global inversion is information about the mechanism there, not a
// harness fault. The outbox arm is gated on loss, staleness, unexpected values,
// misaddressing and the order within each submodel instead. An outbox arm
// without the per-submodel tally cannot pass: the comparison was not made.
func (r ArmResult) GateClean() bool {
	if r.Arm != ArmBasyxOutbox {
		return r.Defects.Clean()
	}
	d := r.Defects
	if d.Lost != 0 || d.Stale != 0 || d.Unexpected != 0 || d.Misaddressed != 0 {
		return false
	}
	return r.Attribution != nil && r.Attribution.SubmodelInvertedPairs == 0
}

// ArmResult is one publisher's verdict for one cell.
type ArmResult struct {
	Arm    Arm    `json:"arm"`
	Topic  string `json:"topic"`
	Schema Schema `json:"schema"`
	// Skipped counts messages on the topic that were not about the probe
	// element (seeding events, other elements) and were therefore not scored.
	Skipped int     `json:"skipped"`
	Defects Defects `json:"defects"`
	// Latency is how long this arm's events took to reach the broker, relative
	// to an independent reader of the database log. It answers the question the
	// defect counters do not: taking publication off the request path is only
	// worth having if what replaces it arrives in time.
	Latency Latency `json:"latency"`
	// Spans decomposes the adapter's own pipeline into its phases, joined to
	// the cell's commits. Set for the adapter arm only — BaSyx' in-request
	// publisher has no pipeline to decompose.
	Spans *SpanStats `json:"spans,omitempty"`
	// RejectedPublishes counts the publishes BaSyx Java's MQTT feature failed
	// to send in this cell and only logged (see RejectCounter): committed
	// writes whose event was never published. Set for the BaSyx arm of MQTT
	// runs only, nil where it was not measured. RejectedErr records why the
	// count is missing when reading the log failed.
	RejectedPublishes *int   `json:"rejected_publishes,omitempty"`
	RejectedErr       string `json:"rejected_err,omitempty"`
	// Attribution is how the arm's events were turned into deliveries, set
	// only for attributed arms (the outbox, and the CDC arms on the pcn
	// workload — see AttributionModeFor). On those arms ObservedEvents counts
	// deliveries, not messages.
	Attribution *Attribution `json:"attribution,omitempty"`
}

// CellResult is one concurrency level, measured once and scored per arm
// against the same ground truth.
type CellResult struct {
	Concurrency int `json:"concurrency"`
	Ops         int `json:"ops"`
	// TruthEvents is the number of commits the change stream recorded for the
	// probe element in this cell — the denominator both arms are held to.
	TruthEvents int `json:"truth_events"`
	// ForeignCommits counts commits on the probe element carrying a value this
	// phase never issued — someone else is writing to it, and the run is not
	// isolated. Non-zero voids the cell.
	ForeignCommits int           `json:"foreign_commits"`
	Duration       time.Duration `json:"-"`
	DurationSec    float64       `json:"duration_sec"`
	// ReaderLag bounds how far every latency in this cell under-reports. It is
	// a property of the ground truth, so it is recorded once for the cell
	// rather than repeated per arm.
	ReaderLag ReaderLag `json:"reader_lag"`
	// Write is the client side of the cell: each write's response time and
	// whether the cell ran at its target rate. Nil for workloads that do not
	// time their writes, so their result files keep their shape.
	Write *WriteStats `json:"write,omitempty"`
	Arms  []ArmResult `json:"arms"`
}

// Result is one harness run: one transport, both arms, the sanity gate and the
// sweep.
type Result struct {
	Config    string    `json:"config"`
	Timestamp time.Time `json:"timestamp"`
	Transport Transport `json:"transport"`
	// AdapterCommit is the adapter commit the run was made at, taken from
	// CAMPAIGN_COMMIT (evaluation/compose/campaign-env.sh) when the file is
	// written. Empty in files written before the campaign recorded it.
	AdapterCommit string `json:"adapter_commit,omitempty"`
	// Backend is the database the ground truth was read from, and with it how
	// many arms the run had. Empty in files written before it was recorded,
	// which were all MongoDB.
	Backend Backend `json:"backend,omitempty"`
	// Workload names what drove the cells. Empty in files written before there
	// was more than one, which were all the value sweep.
	//
	// It is on the run rather than on the cell because one run drives one
	// workload: separating two workloads in the aggregated report is done by
	// giving them distinct run labels, so this field documents the file rather
	// than keying anything.
	Workload    string `json:"workload,omitempty"`
	SubmodelID  string `json:"submodel_id"`
	ElementPath string `json:"element_path"`
	// SubmodelBytes is the dataset's target size in bytes for one submodel,
	// the axis the submodel-size stage of the commit-to-broker measurement
	// varies. It is on the run rather than on the cell because one run is
	// seeded at one size. Omitted for files written before the size stage
	// recorded it.
	SubmodelBytes int `json:"submodel_bytes,omitempty"`
	// StackStart names the stack start the run was measured on
	// (ORDERING_STACK_START, set by run-ordering.sh as "<invocation>/<i>").
	// Repeats on one stack share it, and the aggregate counts distinct values:
	// on PostgreSQL the latency varies per stack start (the replica's COMMIT),
	// so k repeats on one start are not k replicates. Empty in files written
	// before it was recorded, which then count as unknown.
	StackStart string `json:"stack_start,omitempty"`
	// Rates is the fixed write rate per concurrency level in writes per
	// second (ORDERING_RATE), one value per level in the order of the levels
	// (Config.RatesPerLevel). Empty for closed loop. The aggregate keys on it beside the label, so
	// a closed-loop run and a fixed-rate run never fold into one distribution.
	Rates []float64 `json:"rates,omitempty"`
	// Gate is the single-session run that must show no defect at all before
	// any sweep number is worth reading.
	Gate  CellResult   `json:"gate"`
	Cells []CellResult `json:"cells"`
}

// MarshalJSON renders the cell with its duration in seconds, so result files
// are readable and unit-unambiguous.
func (c CellResult) MarshalJSON() ([]byte, error) {
	type alias CellResult
	c.DurationSec = c.Duration.Seconds()
	return json.Marshal(alias(c))
}

// UnmarshalJSON restores Duration from the seconds on the wire. Without it the
// aggregator would silently read zero durations.
func (c *CellResult) UnmarshalJSON(data []byte) error {
	type alias CellResult
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*c = CellResult(a)
	c.Duration = time.Duration(c.DurationSec * float64(time.Second))
	return nil
}

// WriteResult writes r as <config>_<timestamp>.json under dir, creating the
// directory if needed, and returns the file path.
func WriteResult(dir string, r Result) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("ordering: create results dir: %w", err)
	}
	path, err := freeResultPath(dir, r.Config, r.Timestamp)
	if err != nil {
		return "", err
	}
	if r.AdapterCommit == "" {
		r.AdapterCommit = os.Getenv("CAMPAIGN_COMMIT")
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", fmt.Errorf("ordering: marshal result: %w", err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
		return "", fmt.Errorf("ordering: write result: %w", err)
	}
	return path, nil
}

// freeResultPath returns a path under dir that no result file occupies yet.
//
// The name is second-resolution, and repeats of one configuration run back to
// back: two that land in the same second would otherwise silently overwrite
// each other, leaving a "5 repeats" run reporting a median over 4. The suffix
// only appears on an actual collision, so the common name stays readable.
func freeResultPath(dir, config string, ts time.Time) (string, error) {
	stamp := ts.UTC().Format("20060102T150405Z")
	for n := 0; n < 1000; n++ {
		name := fmt.Sprintf("%s_%s.json", config, stamp)
		if n > 0 {
			name = fmt.Sprintf("%s_%s_%d.json", config, stamp, n)
		}
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); os.IsNotExist(err) {
			return path, nil
		} else if err != nil {
			return "", fmt.Errorf("ordering: check result path %s: %w", path, err)
		}
	}
	return "", fmt.Errorf("ordering: no free result name for %s at %s after 1000 tries", config, stamp)
}

// LoadResults reads every *.json in dir as a Result. A file that does not
// parse is an error rather than a skip: a malformed run must not silently
// vanish from the report.
func LoadResults(dir string) ([]Result, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, fmt.Errorf("ordering: list %s: %w", dir, err)
	}
	results := make([]Result, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("ordering: read %s: %w", path, err)
		}
		var r Result
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, fmt.Errorf("ordering: parse %s: %w", path, err)
		}
		if r.Config == "" {
			return nil, fmt.Errorf("ordering: %s: no \"config\" run label", path)
		}
		results = append(results, r)
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("ordering: no result JSONs in %s", dir)
	}
	return results, nil
}

// RenderReport renders the Markdown report: the sanity gate first, because a
// failed gate invalidates everything below it, then one defect table per run.
func RenderReport(results []Result) string {
	var sb strings.Builder

	sb.WriteString("# Dual-write vs. CDC: event ordering\n\n")
	sb.WriteString("BaSyx Java's Kafka/MQTT repository features publish inside the request path: ")
	sb.WriteString("they write the element, read it back, and publish what the read returned, with no ")
	sb.WriteString("transaction spanning the two. The adapter publishes from the database log — the ")
	sb.WriteString("MongoDB change stream, whose delivery order is the oplog order, or the PostgreSQL ")
	sb.WriteString("write-ahead log, delivered in commit order. Both run at the same time against the ")
	sb.WriteString("same load, on separate topics of the same broker, scored against the same ground ")
	sb.WriteString("truth — so run-to-run variance cannot account for a difference between them.\n\n")
	sb.WriteString("**PostgreSQL runs have one arm, not two.** BaSyx Go ships no in-request publisher ")
	sb.WriteString("to compare against, which is the same reason the write-path evaluation has no C1 ")
	sb.WriteString("there. Such a run measures the adapter against the ground truth alone.\n\n")

	sb.WriteString("Several defect classes, not one. The re-read means a value that lost the race is ")
	sb.WriteString("never published while the winner's is published twice, so the damage is loss and ")
	sb.WriteString("duplication as well as reordering — and an event can also arrive intact but at ")
	sb.WriteString("the wrong address.\n\n")
	sb.WriteString("| Defect | Definition |\n|---|---|\n")
	sb.WriteString("| Inversion | broker order contradicts commit order, over pairs present in both |\n")
	sb.WriteString("| Lost | a committed value that no event ever carried |\n")
	sb.WriteString("| Stale | a value published more often than it was committed |\n")
	sb.WriteString("| Misaddressed | an event delivering a committed value under a different idShort path than the one that commit wrote to |\n")
	sb.WriteString("| Unexpected | an event carrying a value that was never committed — a leaking measurement, not a publisher defect |\n\n")

	sb.WriteString("`Misaddressed` is counted against `Checked`, and `Unverifiable` is neither. ")
	sb.WriteString("An arm whose payload format carries no address — BaSyx over MQTT publishes the ")
	sb.WriteString("bare element and puts the address in the topic — has every matched event counted ")
	sb.WriteString("as unverifiable, and its zero in the `Misaddr.` column means *not measured*, not ")
	sb.WriteString("*none found*.\n\n")

	sb.WriteString("Where a cell shows fewer **events** than **commits** on an MQTT run, BaSyx failed ")
	sb.WriteString("to send some publishes after their writes had committed: its MQTT client rejects a ")
	sb.WriteString("publish while its window of QoS 1 publishes in flight is full, and BaSyx only logs ")
	sb.WriteString("the failure. That is a second dual-write loss, at publish time rather than at the ")
	sb.WriteString("re-read. `Rejected` counts the failures BaSyx logged in the cell, and `Events` + ")
	sb.WriteString("`Rejected` = `Commits` when nothing else dropped a message. Each rejected publish ")
	sb.WriteString("either raises `Lost` by one (it carried a value nothing else carried) or lowers ")
	sb.WriteString("`Stale` by one (it was the duplicate), and which of the two is not recoverable — so ")
	sb.WriteString("the re-read loss in such a cell is bounded below by `Stale` and above by `Lost` ")
	sb.WriteString("rather than being a single number. Cells with `Events` = `Commits` are unaffected, ")
	sb.WriteString("as are all Kafka cells.\n\n")

	if len(results) == 0 {
		sb.WriteString("_No runs recorded yet._\n")
		return sb.String()
	}

	for _, r := range results {
		fmt.Fprintf(&sb, "## %s (%s)\n\n", r.Config, r.Transport)
		fmt.Fprintf(&sb, "Probe element `%s` on `%s`, %s.\n\n",
			r.ElementPath, r.SubmodelID, r.Timestamp.UTC().Format(time.RFC3339))
		sb.WriteString(renderGate(r.Gate))
		sb.WriteString(renderCells(r.Cells))
		sb.WriteString(renderAttribution(append([]CellResult{r.Gate}, r.Cells...)))
		sb.WriteString(renderLatency(append([]CellResult{r.Gate}, r.Cells...)))
	}
	return sb.String()
}

// renderLatency renders the commit-to-broker distribution per arm.
//
// It comes after the defect tables because it is only interpretable once they
// are clean: a distribution over surviving events says nothing useful about an
// arm that lost half of them, which is why `Samples` and `Unmatched` are in the
// table rather than in a footnote.
func renderLatency(cells []CellResult) string {
	var sb strings.Builder
	sb.WriteString("### Commit-to-broker latency\n\n")
	sb.WriteString("Broker arrival minus arrival at an independent reader of the database log, ")
	sb.WriteString("both stamped on the host clock in the harness process — one clock, so no skew ")
	sb.WriteString("to reconcile. It is **not** the true commit-to-broker interval: the ground-truth ")
	sb.WriteString("reader has its own delay between the commit and its receipt of the log record, ")
	sb.WriteString("and that delay is subtracted out of every sample. Every figure below therefore ")
	sb.WriteString("under-reports, by the same amount for both arms. `Reader lag` bounds it: the gap ")
	sb.WriteString("between host receipt and the database's own commit instant, which mixes the ")
	sb.WriteString("reader's delay with the host-to-database clock offset and cannot separate them.\n\n")
	sb.WriteString("Negative samples are kept, not clamped. An in-request publisher writes and ")
	sb.WriteString("publishes inside the request, so its event can reach the broker before the commit ")
	sb.WriteString("is readable from the log at all — clamping would erase exactly that.\n\n")

	sb.WriteString("| N | Arm | Samples | p50 | p95 | p99 | min | max | Negative | Unmatched | Reader lag p50 |\n")
	sb.WriteString("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, c := range cells {
		for _, arm := range c.Arms {
			l := arm.Latency
			fmt.Fprintf(&sb, "| %d | %s | %d | %s | %s | %s | %s | %s | %d | %d | %s |\n",
				c.Concurrency, arm.Arm, l.Samples,
				ms(l.P50), ms(l.P95), ms(l.P99), ms(l.Min), ms(l.Max),
				l.Negative, l.Unmatched, readerLagCell(c.ReaderLag))
		}
	}
	sb.WriteString("\n")

	for _, c := range cells {
		for _, arm := range c.Arms {
			sb.WriteString(renderRunSpanCell(arm, c.Concurrency))
		}
	}
	return sb.String()
}

// renderRunSpanCell renders one cell's adapter pipeline decomposition for the
// run report. It is the per-run counterpart of the aggregated table in
// latency_report.go; see renderSpanCell there for what the phases mean.
func renderRunSpanCell(arm ArmResult, concurrency int) string {
	var sb strings.Builder
	if !isPipelineArm(arm.Arm) || arm.Spans == nil {
		return sb.String()
	}
	if !arm.Spans.Collected {
		if arm.Spans.SpansDropped > 0 {
			fmt.Fprintf(&sb, "%s pipeline decomposition for N=%d: **not recorded** — %s.\n\n",
				pipelineArmLabel(arm.Arm), concurrency, arm.Spans.Err)
		}
		return sb.String()
	}
	sp := arm.Spans
	fmt.Fprintf(&sb, "%s pipeline decomposition for N=%d. Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.\n\n",
		pipelineArmLabel(arm.Arm), concurrency)
	sb.WriteString("| Phase | Commits | p50 | p95 | p99 | Share |\n")
	sb.WriteString("|---|---:|---:|---:|---:|---:|\n")
	for _, phase := range phaseOrder {
		ps, ok := sp.Phases[phase]
		if !ok {
			continue
		}
		fmt.Fprintf(&sb, "| %s | %d | %s | %s | %s | %.1f%% |\n",
			phase, ps.Samples, ms(ps.P50), ms(ps.P95), ms(ps.P99), ps.Share*100)
	}
	fmt.Fprintf(&sb, "| **pipeline** | %d | %s | %s | %s | 100%% |\n",
		sp.Commits, ms(sp.Pipeline.P50), ms(sp.Pipeline.P95), ms(sp.Pipeline.P99))
	sb.WriteString("\n")
	sb.WriteString(renderSpanCoverage(sp.Pipeline.P50, arm.Latency.P50))
	fmt.Fprintf(&sb, "Matched commits %d; unmatched %d; orphan spans %d; duplicate commit keys %d.%s\n\n",
		sp.Commits, sp.UnmatchedCommits, sp.OrphanSpans, sp.DuplicateCommits,
		unkeyableNote(sp.UnkeyableCommits))
	return sb.String()
}

// renderSpanCoverage states how much of the cell's end-to-end latency the
// decomposition accounts for.
//
// Without it the two tables sit under each other and invite the assumption that
// the phases add up to the latency above them. They do not: the spans start
// when the adapter has the log record, and everything before that — the wait in
// the database log — is outside them. Naming the remainder turns "handoff is
// 68% of the pipeline" into a statement a reader can size, and makes the case
// where the pipeline explains almost none of the latency impossible to miss.
//
// Both figures are p50s of different populations, so the remainder is an
// order-of-magnitude statement, not an exact decomposition — the wording says
// so.
//
// That also means the two can straddle: the spans are host-clock time inside
// the adapter container and the latency is host-clock time in the harness
// process, so on a cell where the upstream wait is near zero the pipeline p50
// can come out above the end-to-end p50. Subtracting then yields a negative
// "remaining wait" and a share above 100%, which reads as a defect in the
// measurement rather than as the two clocks it actually is. Such a cell gets a
// sentence that says there is nothing left to attribute instead of a number
// that cannot be true.
func renderSpanCoverage(pipeline, endToEnd time.Duration) string {
	if pipeline <= 0 || endToEnd <= 0 {
		return ""
	}
	if pipeline >= endToEnd {
		return fmt.Sprintf(
			"Pipeline p50 %s of end-to-end p50 %s — the decomposition accounts for the whole measured latency; the two are within each other's resolution, so there is no upstream wait left to attribute. The figures come from two different clocks (spans inside the adapter container, latency in the harness process), which is why the pipeline sum can land marginally above the end-to-end figure.\n\n",
			ms(pipeline), ms(endToEnd))
	}
	share := float64(pipeline) / float64(endToEnd) * 100
	return fmt.Sprintf(
		"Pipeline p50 %s of end-to-end p50 %s — the decomposition accounts for about %.0f%% of the measured latency; the remaining %s is the wait before the adapter holds the log record (upstream of every span).\n\n",
		ms(pipeline), ms(endToEnd), share, ms(endToEnd-pipeline))
}

// unkeyableNote appends the unkeyable-entry count to the join-health line, and
// only when there is one. On a healthy run the count is zero and a permanent
// "unkeyable 0" would be four words of noise on every cell; when it is not
// zero, the reader needs it to reconcile the matched-commit count against the
// cell's op count.
func unkeyableNote(n int) string {
	if n == 0 {
		return ""
	}
	return fmt.Sprintf(" %d ground-truth entries carried no join key and are in none of those counts.", n)
}

// ms renders a duration in milliseconds. Signed, and to one decimal: the
// samples straddle zero by design, and a formatter that dropped the sign would
// turn the in-request arm's head start into a delay.
func ms(d time.Duration) string {
	return fmt.Sprintf("%.1f ms", float64(d)/float64(time.Millisecond))
}

// readerLagCell renders the bound, or says it is unavailable. "0.0 ms" would
// read as a reader that kept up perfectly rather than as log records that
// carried no database instant at all.
func readerLagCell(rl ReaderLag) string {
	if rl.Samples == 0 {
		return "n/a"
	}
	return ms(rl.P50)
}

// renderGate renders the single-session verdict. It comes first and says so
// loudly when it failed: a sweep run on a harness that cannot get concurrency 1
// right reports its own defects, not the publishers'.
func renderGate(gate CellResult) string {
	var sb strings.Builder
	sb.WriteString("### Sanity gate (concurrency 1)\n\n")
	failed := false
	outbox := false
	for _, arm := range gate.Arms {
		if !arm.GateClean() {
			failed = true
		}
		if arm.Arm == ArmBasyxOutbox {
			outbox = true
		}
	}
	if failed {
		sb.WriteString("**FAILED** — with one session there is no race to lose, so a non-zero counter here ")
		sb.WriteString("means the measurement is defective. Every number below is void.\n\n")
	} else if outbox {
		sb.WriteString("Passed: every arm met its gate criterion without concurrency.\n\n")
	} else {
		sb.WriteString("Passed: both arms reported zero of every defect class without concurrency.\n\n")
	}
	if outbox {
		fmt.Fprintf(&sb, "The `%s` arm is gated on loss, staleness, unexpected values and the order within each submodel. "+
			"Its global inversions are information only: BaSyx Go's outbox orders per submodel, not across submodels.\n\n",
			ArmBasyxOutbox)
	}
	sb.WriteString(defectTable([]CellResult{gate}))
	return sb.String()
}

// renderAttribution renders how the attributed arms' events became
// deliveries, and the order within each submodel. Empty when no arm of the run
// was attributed, so every other report keeps its shape.
func renderAttribution(cells []CellResult) string {
	attributed := false
	for _, c := range cells {
		for _, arm := range c.Arms {
			if arm.Attribution != nil {
				attributed = true
			}
		}
	}
	if !attributed {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("### Attribution\n\n")
	sb.WriteString("An `identity` arm delivers one value per event, and a repeated value is a duplicate. ")
	sb.WriteString("A `snapshot` arm's event carries the whole Records collection, so a value counts as delivered ")
	sb.WriteString("by the first event that carries it. `Redundant` events delivered no new value, `Coalesced` ")
	sb.WriteString("events more than one. `Carried over` values belong to an earlier cell, and `Foreign` events ")
	sb.WriteString("concern submodels outside the run (the stack's seed). Both are excluded from scoring. ")
	sb.WriteString("`Per-submodel inversions` compare the order within each submodel only. ")
	sb.WriteString("`Events` counts the events that carry a value of the run, so events without a value ")
	sb.WriteString("(the outbox's `submodel.updated.v1`) and foreign ones are not in it.\n\n")
	sb.WriteString("| N | Arm | Mode | Events | Deliveries | Redundant | Coalesced | Carried over | Foreign | Submodels | Per-submodel inversions |\n")
	sb.WriteString("|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, c := range cells {
		for _, arm := range c.Arms {
			a := arm.Attribution
			if a == nil {
				continue
			}
			fmt.Fprintf(&sb, "| %d | %s | %s | %d | %d | %d | %d | %d | %d | %d | %d/%d |\n",
				c.Concurrency, arm.Arm, a.Mode, a.Carriers, arm.Defects.ObservedEvents,
				a.Redundant, a.Coalesced, a.CarriedOver, a.ForeignSubmodel, a.Submodels,
				a.SubmodelInvertedPairs, a.SubmodelComparablePairs)
		}
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderCells(cells []CellResult) string {
	var sb strings.Builder
	sb.WriteString("### Sweep\n\n")
	if len(cells) == 0 {
		sb.WriteString("_No sweep cells recorded._\n\n")
		return sb.String()
	}
	sb.WriteString(defectTable(cells))
	return sb.String()
}

func defectTable(cells []CellResult) string {
	var sb strings.Builder
	// The Rejected column exists only where it was measured (the BaSyx arm of
	// an MQTT run), so Kafka and PostgreSQL tables keep their shape.
	withRejected := false
	for _, c := range cells {
		for _, arm := range c.Arms {
			if arm.RejectedPublishes != nil || arm.RejectedErr != "" {
				withRejected = true
			}
		}
	}
	sb.WriteString("| N | Arm | Topic | Commits | Events | Inversion rate | Inverted/comparable | Lost | Stale | Misaddr./checked | Unverif. | Unexpected |")
	if withRejected {
		sb.WriteString(" Rejected |")
	}
	sb.WriteString("\n|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	if withRejected {
		sb.WriteString("---:|")
	}
	sb.WriteString("\n")
	for _, c := range cells {
		for _, arm := range c.Arms {
			d := arm.Defects
			fmt.Fprintf(&sb, "| %d | %s | `%s` | %d | %d | %.4f%% | %d/%d | %d | %d | %d/%d | %d | %d |",
				c.Concurrency, arm.Arm, arm.Topic, c.TruthEvents, d.ObservedEvents,
				d.InversionRate*100, d.InvertedPairs, d.ComparablePairs, d.Lost, d.Stale,
				d.Misaddressed, d.AddressChecked, d.AddressUnverifiable, d.Unexpected)
			if withRejected {
				sb.WriteString(" " + rejectedCell(arm) + " |")
			}
			sb.WriteString("\n")
		}
	}
	sb.WriteString("\n")
	return sb.String()
}

// rejectedCell renders an arm's rejected-publish count: the number, "n/a"
// where reading the log failed, "—" for an arm it does not apply to.
func rejectedCell(arm ArmResult) string {
	switch {
	case arm.RejectedPublishes != nil:
		return fmt.Sprint(*arm.RejectedPublishes)
	case arm.RejectedErr != "":
		return "n/a"
	default:
		return "—"
	}
}
