package ordering

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// LatencyConstants are the run parameters the result JSONs do not carry but
// that no figure below is interpretable without. They come from the caller
// because they are properties of the stack, not of the measurement.
type LatencyConstants struct {
	// Dataset describes the seeded repository, e.g. "synthetic, 40000 shells,
	// p50 8.8 kB per submodel".
	Dataset string
	// SubmodelBytes is the target document size the dataset was generated at.
	// It is the axis Stage 2 varies and must be stated even when there is only
	// one value, or a later size sweep cannot be compared against this run.
	SubmodelBytes string
	// ContainerLimits, BasyxJava, BasyxGo and AdapterCommit pin the software
	// and the resources the numbers were produced under.
	ContainerLimits string
	BasyxJava       string
	BasyxGo         string
	AdapterCommit   string
	// Notes is free text appended verbatim.
	Notes string
}

// RenderLatencyReport renders the commit-to-broker latency report from the
// curated result JSONs.
//
// It is deliberately blunt about what the number is not. The measured quantity
// is broker arrival minus arrival at an independent log reader, which
// under-reports the true commit-to-broker interval by that reader's own delay;
// and the two arms do not have the same ack semantics on MQTT. A report that
// printed the percentiles without both caveats would be quoted without them.
func RenderLatencyReport(results []Result, c LatencyConstants) string {
	var sb strings.Builder

	sb.WriteString("# Commit-to-broker event latency\n\n")
	sb.WriteString("**Generated — do not hand-edit.** Rendered by ")
	sb.WriteString("`ordering.RenderLatencyReport` via `TestRenderLatencyReport`.\n\n")

	sb.WriteString("## What is measured\n\n")
	sb.WriteString("The write-path evaluation measures what the adapter *costs BaSyx*. This measures ")
	sb.WriteString("what the adapter itself *takes*: the interval between a commit landing in the ")
	sb.WriteString("database log and the corresponding event reaching the broker. Taking publication ")
	sb.WriteString("off the request path is only worth having if what replaces it arrives in time, ")
	sb.WriteString("and that is the question the defect counters do not answer.\n\n")

	sb.WriteString("Concretely: **broker arrival minus arrival at a minimal independent reader of the ")
	sb.WriteString("database log**, both stamped with `time.Now()` in the harness process. Both readers ")
	sb.WriteString("live in that one process, so the difference is free of clock skew by construction. ")
	sb.WriteString("The database's own commit timestamp is *not* subtracted from a broker-side one: ")
	sb.WriteString("those are two foreign clocks and nothing reconciles them.\n\n")

	sb.WriteString("### Three limits, stated up front\n\n")
	sb.WriteString("1. **It under-reports.** The ground-truth reader has its own delay between the ")
	sb.WriteString("commit and its receipt of the log record, and that delay is subtracted out of every ")
	sb.WriteString("sample. `Reader lag` bounds it — the gap between host receipt and the database's own ")
	sb.WriteString("commit instant — but that gap also contains the host-to-database clock offset and ")
	sb.WriteString("cannot be separated from it, so it is a bound and not a correction.\n")
	sb.WriteString("2. **Negative samples are real, not noise.** BaSyx' repository features publish ")
	sb.WriteString("inside the request, so an event can reach the broker before the commit is readable ")
	sb.WriteString("from the log at all. Samples are kept signed; clamping at zero would erase exactly ")
	sb.WriteString("the in-request publisher's head start, which is a finding and not an artefact.\n")
	sb.WriteString("3. **Ack semantics differ by transport.** Both arms publish to MQTT at QoS 1, which ")
	sb.WriteString("is acknowledged once the broker holds the message, while Kafka runs wait for ")
	sb.WriteString("`acks=all`, the replicated write. A Kafka figure and an MQTT figure are therefore ")
	sb.WriteString("not the same quantity, and the comparison to draw is between arms within a ")
	sb.WriteString("transport, never across transports. MQTT sets measured before the campaign of ")
	sb.WriteString("2026-12 ran the adapter at QoS 0, which returns on handoff ")
	sb.WriteString("(`docs/measurement-validity.md`). ")
	sb.WriteString("Over NATS the adapter publishes through JetStream and waits for the stream's ack, ")
	sb.WriteString("the stored write. Runs on PostgreSQL and over NATS have the adapter arm alone.\n\n")

	sb.WriteString("### Which cell compares the arms\n\n")
	sb.WriteString("**N=1 is the comparison.** There both arms deliver every committed value, so the two ")
	sb.WriteString("percentile columns describe the same population and the difference between them is the ")
	sb.WriteString("mechanism — what it costs to publish from the log rather than from inside the request.\n\n")
	sb.WriteString("**At N=10 only the adapter's figure is interpretable.** The in-request arm loses most of ")
	sb.WriteString("its events there, so its distribution is over survivors — and the survivors are not a ")
	sb.WriteString("random sample. A re-read publisher publishes whatever the read returned, which is the ")
	sb.WriteString("value of whichever write committed last before that read; the events that survive are ")
	sb.WriteString("therefore systematically the ones whose commit was most recent, i.e. the fast ones. Its ")
	sb.WriteString("N=10 latency is biased low by an amount the data cannot recover. Read that row as ")
	sb.WriteString("*behaviour under load for the arm that delivered everything*, not as a comparison.\n\n")

	sb.WriteString("### What is not measured\n\n")
	sb.WriteString("The decomposition below is the adapter's own *pipeline* time — what a change costs ")
	sb.WriteString("once its log record is in hand — and it does not include the wait between the ")
	sb.WriteString("commit and the adapter pulling the record from the log. That wait is upstream of ")
	sb.WriteString("the spans (in the database log the source pulls from, which the adapter does not ")
	sb.WriteString("control), so the end-to-end figure above and the sum of the spans can differ by ")
	sb.WriteString("exactly that upstream delay. The spans are also host-clock time *inside the adapter ")
	sb.WriteString("container*; the end-to-end figures are host-clock time in the harness process, so ")
	sb.WriteString("the two are compared by shape, not subtracted.\n\n")

	sb.WriteString(renderLatencyConstants(c))

	aggs := AggregateLatency(results)
	if len(aggs) == 0 {
		sb.WriteString("_No runs recorded yet._\n")
		return sb.String()
	}
	for _, agg := range aggs {
		sb.WriteString(renderLatencyAggregate(agg))
	}
	sb.WriteString(renderSizeAxis(aggs))
	if c.Notes != "" {
		sb.WriteString("## Notes\n\n")
		sb.WriteString(c.Notes)
		sb.WriteString("\n")
	}
	return sb.String()
}

func renderLatencyConstants(c LatencyConstants) string {
	var sb strings.Builder
	sb.WriteString("## Run constants\n\n")
	sb.WriteString("| Constant | Value |\n|---|---|\n")
	for _, row := range [][2]string{
		{"Dataset", c.Dataset},
		{"Submodel size", c.SubmodelBytes},
		{"Container limits", c.ContainerLimits},
		{"BaSyx Java", c.BasyxJava},
		{"BaSyx Go", c.BasyxGo},
		{"Adapter commit", c.AdapterCommit},
	} {
		value := row[1]
		if value == "" {
			// Named rather than dropped: a missing constant is a gap in the
			// record, and a table that simply omitted the row would read as if
			// the constant did not apply.
			value = "_not recorded_"
		}
		fmt.Fprintf(&sb, "| %s | %s |\n", row[0], value)
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderLatencyAggregate(agg LatencyAggregate) string {
	var sb strings.Builder
	backend := agg.Backend
	if backend == "" {
		backend = BackendMongo
	}
	fmt.Fprintf(&sb, "## %s (%s, %s)\n\n", agg.Config, backend, agg.Transport)
	// The header names the starts only when every repeat recorded one, so
	// its two counts always refer to the same files.
	if agg.Backend == BackendPostgres && agg.StackStarts > 0 && agg.UnknownStackStarts == 0 {
		fmt.Fprintf(&sb, "%d repeat(s) on %d stack start(s); median with min–max range across them.\n\n", agg.Repeats, agg.StackStarts)
	} else {
		fmt.Fprintf(&sb, "%d repeat(s); median with min–max range across them.\n\n", agg.Repeats)
	}
	if agg.SharesStackStarts() {
		fmt.Fprintf(&sb, "> **%d repeat(s) on %d stack start(s).** Repeats on one stack share its start-to-start variance, ",
			agg.Repeats-agg.UnknownStackStarts, agg.StackStarts)
		sb.WriteString("so the range below understates the dispersion. Measure one repeat per stack start.\n\n")
	}
	if agg.Backend == BackendPostgres && agg.UnknownStackStarts > 0 {
		fmt.Fprintf(&sb, "%d repeat(s) did not record their stack start.\n\n", agg.UnknownStackStarts)
	}

	if len(agg.Rates) > 0 {
		fmt.Fprintf(&sb, "Fixed write rate per concurrency level: %s writes/s.\n\n", renderRates(agg.Rates))
	}
	if agg.RateNotHeld > 0 {
		fmt.Fprintf(&sb, "> **%d cell(s) missed their write rate** (more than %.0f %% of the writes late, or below %.0f %% of the target). ",
			agg.RateNotHeld, MaxLateShare*100, MinAchievedShare*100)
		sb.WriteString("Those cells ran at another rate than stated, so the arms are not compared at the stated load.\n\n")
	}
	if agg.GateRateNotHeld > 0 {
		fmt.Fprintf(&sb, "> **The sanity gate missed its write rate of %g writes/s in %d repeat(s).** ",
			agg.GateRate, agg.GateRateNotHeld)
		sb.WriteString("The acceptance check then ran at another load than stated. The comparison of the arms is not affected.\n\n")
	}
	if !agg.GateClean {
		sb.WriteString("> **The sanity gate failed in at least one repeat.** With a single session ")
		sb.WriteString("there is no race to lose, so a non-zero defect counter there means the harness ")
		sb.WriteString("is measuring itself. Every latency below is void until that is settled.\n\n")
	}
	if !agg.hasArm(ArmBasyx) && !agg.hasArm(ArmBasyxOutbox) {
		switch {
		case backend == BackendPostgres:
			sb.WriteString("One arm only: BaSyx Go ships no in-request publisher to compare against. ")
		case agg.Transport == TransportNATS:
			sb.WriteString("One arm only: BaSyx Java ships no NATS publisher to compare against. ")
		default:
			sb.WriteString("One arm only: this run has no BaSyx arm. ")
		}
		sb.WriteString("The adapter is measured against the ground truth alone.\n\n")
	}

	sb.WriteString("| N | Arm | k | Samples | p50 | p95 | p99 | Negative | Unmatched | Reader lag p50 |\n")
	sb.WriteString("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, cell := range agg.Cells {
		fmt.Fprintf(&sb, "| %d | %s | %d | %d | %s | %s | %s | %d | %d | %s |\n",
			cell.Concurrency, cell.Arm, cell.Repeats, cell.Samples,
			renderSpread(cell.P50), renderSpread(cell.P95), renderSpread(cell.P99),
			cell.Negative, cell.Unmatched, renderLagSpread(cell))
	}
	sb.WriteString("\n")

	sb.WriteString(renderWrites(agg.Writes))

	for _, cell := range agg.Cells {
		sb.WriteString(renderSpanCell(cell))
	}
	return sb.String()
}

// renderWrites renders the client side: how long a write took until the
// server answered, per level. Empty for workloads that do not time writes.
func renderWrites(cells []WriteCell) string {
	if len(cells) == 0 {
		return ""
	}
	var sb strings.Builder
	sb.WriteString("### Client write time\n\n")
	sb.WriteString("Time from sending a write to the server's answer, measured by the load generator. ")
	sb.WriteString("It is what a writer pays for the configuration under test, independent of any broker.\n\n")
	if slices.ContainsFunc(cells, func(c WriteCell) bool { return c.TargetRate > 0 }) {
		fmt.Fprintf(&sb, "Late writes started more than %v after their scheduled time because the writer's previous write "+
			"had not returned. Every write is timed from its send, so a late write's wait is not in these percentiles.\n\n",
			lateTolerance)
	}
	sb.WriteString("| N | k | Writes | Target rate | Achieved rate | Late | p50 | p95 | p99 |\n")
	sb.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, c := range cells {
		target := "closed loop"
		if c.TargetRate > 0 {
			target = fmt.Sprintf("%g/s", c.TargetRate)
		}
		fmt.Fprintf(&sb, "| %d | %d | %d | %s | %s | %d | %s | %s | %s |\n",
			c.Concurrency, c.Repeats, c.Samples, target, renderRateRange(c.AchievedRate), c.Late,
			renderSpread(c.P50), renderSpread(c.P95), renderSpread(c.P99))
	}
	sb.WriteString("\n")
	return sb.String()
}

func renderRates(rates []float64) string {
	parts := make([]string, len(rates))
	for i, r := range rates {
		parts[i] = fmt.Sprintf("%g", r)
	}
	return strings.Join(parts, ", ")
}

// renderRateRange renders the achieved rates as median with range.
func renderRateRange(rates []float64) string {
	if len(rates) == 0 {
		return "—"
	}
	s := slices.Clone(rates)
	slices.Sort(s)
	med := s[len(s)/2]
	if s[0] == s[len(s)-1] {
		return fmt.Sprintf("%.1f/s", med)
	}
	return fmt.Sprintf("%.1f/s (%.1f–%.1f)", med, s[0], s[len(s)-1])
}

// renderSpanCell renders one cell's pipeline decomposition — where the adapter
// spent the time between picking a commit's log record up and durably
// checkpointing after publishing it. It is the answer to "what does the
// adapter itself take?" that the end-to-end figures cannot give.
//
// The phases are named after the adapter's span kinds; each row reports the
// per-commit phase duration (p50 over the commits) and its median share of the
// commit's total pipeline time. `Commit`/`Unmatched`/`Orphan` are the join's
// own health: a systematic mismatch between the span stream and the ground
// truth shows up there, not as a silent gap.
func renderSpanCell(cell LatencyCell) string {
	var sb strings.Builder
	if !isPipelineArm(cell.Arm) {
		return sb.String()
	}
	label := pipelineArmLabel(cell.Arm)
	sp := cell.Spans
	if !sp.Collected || sp.Repeats == 0 {
		sb.WriteString(fmt.Sprintf("%s pipeline decomposition for N=%d: **not recorded** — the %s's ", label, cell.Concurrency, strings.ToLower(label)))
		if sp.SpansDropped > 0 {
			sb.WriteString(fmt.Sprintf("span buffer dropped %d spans, which the join would count as zero time.\n\n", sp.SpansDropped))
		} else {
			sb.WriteString("span stream was not readable (container log or EVENT_METRICS).\n\n")
		}
		return sb.String()
	}
	fmt.Fprintf(&sb, "%s pipeline decomposition for N=%d (%d repeat(s)). Spans joined to commits by the backend's own commit id where it has one, by the commit instant otherwise.\n\n",
		label, cell.Concurrency, sp.Repeats)
	sb.WriteString("| Phase | Commits | p50 | Share of pipeline time |\n")
	sb.WriteString("|---|---:|---:|---:|\n")
	for _, phase := range phaseOrder {
		pc, ok := sp.Phases[phase]
		if !ok {
			continue
		}
		fmt.Fprintf(&sb, "| %s | %d | %s | %s |\n",
			phase, pc.Samples, renderSpread(pc.P50), renderShare(pc.Share))
	}
	fmt.Fprintf(&sb, "| **pipeline** | %d | %s | 100%% |\n",
		sp.Commits, renderSpread(sp.Pipeline))
	sb.WriteString("\n")
	sb.WriteString("`handoff` is the source waiting for the pipeline to take the item, not work being done — ")
	sb.WriteString("its share is queue depth. The phases are sequential *for one commit*, which is why ")
	sb.WriteString("they divide that commit's pipeline time between them; across commits they overlap, because a ")
	sb.WriteString("commit's handoff is spent on its predecessor's publish and store. The division is not exhaustive: ")
	sb.WriteString("a little in-memory work sits between the span boundaries and is counted in none of them, so the ")
	sb.WriteString("phases sum to slightly less than the pipeline span they are shares of.\n\n")
	sb.WriteString(renderSpanCoverage(sp.Pipeline.Median, cell.P50.Median))
	fmt.Fprintf(&sb, "Matched commits %d; unmatched %d; orphan spans %d; duplicate commit keys %d.%s\n\n",
		sp.Commits, sp.UnmatchedCommits, sp.OrphanSpans, sp.DuplicateCommits,
		unkeyableNote(sp.UnkeyableCommits))
	return sb.String()
}

// renderShare prints a per-repeat share of pipeline time as a percentage, with
// the range when there is more than one repeat.
func renderShare(s RatioSpread) string {
	if s.Min == s.Max {
		return fmt.Sprintf("%.1f%%", s.Median*100)
	}
	return fmt.Sprintf("%.1f%% (%.1f–%.1f%%)", s.Median*100, s.Min*100, s.Max*100)
}

// renderSpread prints the median, with the range only when there is more than
// one repeat. A zero-width range printed beside a single measurement would
// suggest a dispersion nobody measured.
func renderSpread(s Spread) string {
	if s.Min == s.Max {
		return ms(s.Median)
	}
	return fmt.Sprintf("%s (%s–%s)", ms(s.Median), msBare(s.Min), msBare(s.Max))
}

func renderLagSpread(cell LatencyCell) string {
	if cell.ReaderLagSamples == 0 {
		return "n/a"
	}
	return renderSpread(cell.ReaderLagP50)
}

// msBare renders a duration in milliseconds without the unit, for the inside of
// a range where the unit is already on the median.
func msBare(d time.Duration) string {
	return fmt.Sprintf("%.1f", float64(d)/float64(time.Millisecond))
}

// renderSizeAxis lays the commit-to-broker p50 out over the dataset size, one
// table per backend and probe placement, when at least one run recorded a size.
//
// It exists for the submodel-size stage of the commit-to-broker measurement:
// Stage 1 measured one size and the abstract's percentages rest on it, so the
// size dependence of the two backends has to be shown rather than assumed. The
// two placements are the ticket's trap table — a probe whose *root* is one row
// (top-level on PostgreSQL) versus a probe whose root is the whole submodel
// subtree (nested inside the dataset's Payload container). Measuring both keeps
// "the cost scales with the root element" from being read as "the cost scales
// with the backend".
func renderSizeAxis(aggs []LatencyAggregate) string {
	keys, groups := sizeAxisGroups(aggs)
	if len(keys) == 0 {
		return ""
	}
	conflicted := map[sizeAxisKey]bool{}
	var conflicts []string
	for _, key := range keys {
		if c := groupConflicts(key, groups[key]); len(c) > 0 {
			conflicted[key] = true
			conflicts = append(conflicts, c...)
		}
	}

	var sb strings.Builder
	sb.WriteString("## Submodel-size axis\n\n")
	sb.WriteString("The commit-to-broker p50 of the adapter arm at the measured dataset sizes, one snapshot and ")
	sb.WriteString("stack rebuild per size. Only the adapter arm is shown: at N=10 the in-request arm's ")
	sb.WriteString("distribution is over survivors (see above) and its figure is not interpretable. ")
	sb.WriteString("`vs. smallest` is the row's p50 over the smallest size of its group — the Stage-1 ")
	sb.WriteString("~8.8 kB baseline when it is present, whose ratio is 1.0 by definition. Groups are kept apart ")
	sb.WriteString("by transport as well as backend and placement: a Kafka figure and an MQTT figure are not ")
	sb.WriteString("the same quantity, so mixing them into one ratio base would be the same defect the main ")
	sb.WriteString("table warns about.\n\n")
	sb.WriteString("The two placements are the ticket's trap table. A **top-level** probe's root is one ")
	sb.WriteString("row, so on PostgreSQL the document size never reaches the publish path; a probe ")
	sb.WriteString("**nested inside the dataset's Payload container** has the whole submodel as its root, ")
	sb.WriteString("so on PostgreSQL the cost scales with the submodel like it already does on MongoDB — ")
	sb.WriteString("where every PATCH rewrites and re-emits the whole document regardless of placement. ")
	sb.WriteString("A flat PostgreSQL/nested column would therefore be an artefact of the probe's position, ")
	sb.WriteString("and measuring only one placement could not tell that apart from a backend property.\n\n")
	if len(conflicts) > 0 {
		sb.WriteString("**Not curated.** More than one run set feeds a cell of this table, so the ")
		sb.WriteString("ratios of the affected groups are withheld rather than based on whichever set ")
		sb.WriteString("sorted first. Keep one set per cell in the curated directory:\n\n")
		for _, c := range conflicts {
			sb.WriteString("- " + c + "\n")
		}
		sb.WriteString("\n")
	}
	sb.WriteString("| Backend | Transport | Placement | Submodel | N=1 p50 | N=10 p50 | N=1 vs. smallest | N=10 vs. smallest |\n")
	sb.WriteString("|---|---|---|---:|---:|---:|---:|---:|\n")
	for _, key := range keys {
		rows := groups[key]
		baseN1, baseN10 := rows[0].n1, rows[0].n10
		for _, r := range rows {
			ratioN1, ratioN10 := renderSizeRatio(r.n1, baseN1), renderSizeRatio(r.n10, baseN10)
			if conflicted[key] {
				ratioN1, ratioN10 = "n/a", "n/a"
			}
			fmt.Fprintf(&sb, "| %s | %s | %s | %d B | %s | %s | %s | %s |\n",
				key.backend, key.transport, key.placement, r.size,
				renderSizeP50(r.n1), renderSizeP50(r.n10), ratioN1, ratioN10)
		}
	}
	sb.WriteString("\n")
	return sb.String()
}

// sizeAxisKey is one group of the size axis. The sizes of a group share a ratio
// base, so only runs of one backend, transport and probe placement may meet in
// it.
type sizeAxisKey struct {
	backend   Backend
	transport Transport
	placement string
}

// sizeAxisRow is one run label's cell on the size axis.
type sizeAxisRow struct {
	label string
	size  int
	n1    Spread
	n10   Spread
}

// sizeAxisGroups collects the aggregates that belong on the size axis, grouped
// and sorted: groups by backend, transport and placement, rows by size and then
// label, so the order (and with it the ratio base) never depends on the input.
func sizeAxisGroups(aggs []LatencyAggregate) ([]sizeAxisKey, map[sizeAxisKey][]sizeAxisRow) {
	groups := map[sizeAxisKey][]sizeAxisRow{}
	var keys []sizeAxisKey
	for _, agg := range aggs {
		if agg.SubmodelBytes <= 0 {
			continue
		}
		placement, ok := placementName(agg.Workload)
		if !ok {
			continue
		}
		backend := agg.Backend
		if backend == "" {
			backend = BackendMongo
		}
		key := sizeAxisKey{backend: backend, transport: agg.Transport, placement: placement}
		if _, seen := groups[key]; !seen {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], sizeAxisRow{
			label: agg.Config,
			size:  agg.SubmodelBytes,
			n1:    sizeAxisCell(agg, 1),
			n10:   sizeAxisCell(agg, 10),
		})
	}
	slices.SortFunc(keys, func(a, b sizeAxisKey) int {
		if c := strings.Compare(string(a.backend), string(b.backend)); c != 0 {
			return c
		}
		if c := strings.Compare(string(a.transport), string(b.transport)); c != 0 {
			return c
		}
		return strings.Compare(a.placement, b.placement)
	})
	for _, rows := range groups {
		slices.SortFunc(rows, func(a, b sizeAxisRow) int {
			if a.size != b.size {
				return a.size - b.size
			}
			return strings.Compare(a.label, b.label)
		})
	}
	return keys, groups
}

// groupConflicts names every size of one group that more than one run label
// measured. Such a cell has two answers and the table can show neither as the
// group's figure: a diagnostic set, or a pre-images-off arm, beside the curated
// one would otherwise pass for a second row of the same measurement.
func groupConflicts(key sizeAxisKey, rows []sizeAxisRow) []string {
	bySize := map[int][]string{}
	var sizes []int
	for _, r := range rows {
		if _, seen := bySize[r.size]; !seen {
			sizes = append(sizes, r.size)
		}
		bySize[r.size] = append(bySize[r.size], r.label)
	}
	var out []string
	for _, size := range sizes {
		if labels := bySize[size]; len(labels) > 1 {
			out = append(out, fmt.Sprintf("%s | %s | %s | %d B: %s",
				key.backend, key.transport, key.placement, size, strings.Join(labels, ", ")))
		}
	}
	return out
}

// sizeAxisConflicts lists every size-axis cell fed by more than one run label.
func sizeAxisConflicts(aggs []LatencyAggregate) []string {
	keys, groups := sizeAxisGroups(aggs)
	var out []string
	for _, key := range keys {
		out = append(out, groupConflicts(key, groups[key])...)
	}
	return out
}

// SizeAxisConflicts reports the size-axis cells that more than one run label of
// results measured. A curated report must have none, and TestRenderLatencyReport
// refuses to write one that does.
func SizeAxisConflicts(results []Result) []string {
	return sizeAxisConflicts(AggregateLatency(results))
}

// placementName maps a workload onto its probe placement on the size axis. The
// value sweep (and the empty default of files written before workloads were
// recorded) probes a top-level element; the nested workload probes inside the
// dataset's Payload container. The rename and delete workloads probe structures
// of their own that the size axis does not measure, and are reported as off it.
func placementName(workload string) (string, bool) {
	switch workload {
	case "", string(WorkloadValueSweep):
		return "top-level", true
	case string(WorkloadNested):
		return "nested", true
	default:
		return "", false
	}
}

// sizeAxisCell returns the adapter arm's p50 spread at the given concurrency
// level, or the zero Spread when the run did not measure it.
func sizeAxisCell(agg LatencyAggregate, concurrency int) Spread {
	for _, cell := range agg.Cells {
		if cell.Concurrency == concurrency && cell.Arm == ArmAdapter {
			return cell.P50
		}
	}
	return Spread{}
}

// renderSizeP50 renders a size-axis cell, or says it is absent. The zero Spread
// is how a missing cell reads; "0.0 ms" would suggest a measurement.
func renderSizeP50(s Spread) string {
	if s.Min == 0 && s.Max == 0 {
		return "n/a"
	}
	return renderSpread(s)
}

// renderSizeRatio renders a cell's p50 over the group's smallest size, or says
// the reference is missing.
func renderSizeRatio(cell, base Spread) string {
	if base.Median == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.2f×", float64(cell.Median)/float64(base.Median))
}
