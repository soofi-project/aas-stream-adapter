package ordering

import (
	"fmt"
	"sort"
	"strings"
)

// RenderOrderingTable renders the summary ordering table from a set of repeats
// of one run label: per concurrency level, the baseline's loss and inversions
// over the repeats, and the worst defect count of the pipeline arm.
//
// It is the single source of the summary ordering table. Every figure is a
// median over the repeats, with the min-max range in parentheses when the
// repeats disagree, because the Kafka baseline is deterministic enough to
// quote as one number and the MQTT baseline (its client rejects publishes
// under load, so message counts vary) is not.
//
// Runs that counted BaSyx' rejected publishes (MQTT) get a "Baseline rejected"
// column: committed writes whose publish failed and was only logged, the part
// of the baseline loss that is not the re-read. Runs without the count keep
// the original columns.
//
// results must all carry the same Config; the caller groups them.
func RenderOrderingTable(results []Result) string {
	if len(results) == 0 {
		return "_No runs._\n"
	}
	loss := map[int][]int{}
	inv := map[int][]int{}
	rate := map[int][]float64{}
	rejected := map[int][]int{}
	pipelineWorst := map[int]int{}
	commits := map[int]int{}
	outboxLeftOut := false
	var levels []int
	for _, r := range results {
		for _, c := range r.Cells {
			if _, ok := loss[c.Concurrency]; !ok {
				levels = append(levels, c.Concurrency)
				loss[c.Concurrency] = nil
			}
			commits[c.Concurrency] = c.TruthEvents
			for _, a := range c.Arms {
				d := a.Defects
				if a.Arm == ArmBasyxOutbox {
					// BaSyx Go's outbox is no dual-write baseline: it promises
					// order per submodel only, so its global inversions are
					// information, not defects (see GateClean). Its loss and
					// per-submodel order are in the run report and its timing
					// in the latency report, so it is left out here rather
					// than miscounted as a baseline.
					outboxLeftOut = true
					continue
				}
				if isPipelineArm(a.Arm) {
					worst := d.Lost + d.Stale + d.InvertedPairs + d.Misaddressed + d.Unexpected
					if worst > pipelineWorst[c.Concurrency] {
						pipelineWorst[c.Concurrency] = worst
					}
					continue
				}
				loss[c.Concurrency] = append(loss[c.Concurrency], d.Lost)
				inv[c.Concurrency] = append(inv[c.Concurrency], d.InvertedPairs)
				rate[c.Concurrency] = append(rate[c.Concurrency], d.InversionRate*100)
				if a.RejectedPublishes != nil {
					rejected[c.Concurrency] = append(rejected[c.Concurrency], *a.RejectedPublishes)
				}
			}
		}
	}
	sort.Ints(levels)

	var sb strings.Builder
	fmt.Fprintf(&sb, "Run label `%s`, %d repeats. Median over repeats, range in parentheses when the repeats differ.\n\n", results[0].Config, len(results))
	if len(rejected) == 0 {
		sb.WriteString("| N | Commits | Baseline loss | Baseline inversions; rate | Pipeline arm: worst defect count |\n|---:|---:|---:|---:|---:|\n")
		for _, n := range levels {
			fmt.Fprintf(&sb, "| %d | %d | %s | %s; %s | %d |\n", n, commits[n],
				spreadInts(loss[n]), spreadInts(inv[n]), spreadFloats(rate[n]), pipelineWorst[n])
		}
	} else {
		sb.WriteString("| N | Commits | Baseline loss | Baseline rejected | Baseline inversions; rate | Pipeline arm: worst defect count |\n|---:|---:|---:|---:|---:|---:|\n")
		for _, n := range levels {
			fmt.Fprintf(&sb, "| %d | %d | %s | %s | %s; %s | %d |\n", n, commits[n],
				spreadInts(loss[n]), spreadInts(rejected[n]), spreadInts(inv[n]), spreadFloats(rate[n]), pipelineWorst[n])
		}
	}
	sb.WriteString("\n")
	if outboxLeftOut {
		sb.WriteString("BaSyx Go's outbox arm is not a baseline and is left out of this table: see the run report for its per-submodel order and the latency report for its timing.\n\n")
	}
	return sb.String()
}

func spreadInts(v []int) string {
	if len(v) == 0 {
		return "—"
	}
	s := append([]int(nil), v...)
	sort.Ints(s)
	med := s[len(s)/2]
	if s[0] == s[len(s)-1] {
		return fmt.Sprint(med)
	}
	return fmt.Sprintf("%d (%d–%d)", med, s[0], s[len(s)-1])
}

func spreadFloats(v []float64) string {
	if len(v) == 0 {
		return "—"
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	med := s[len(s)/2]
	if s[0] == s[len(s)-1] {
		return fmt.Sprintf("%.3f%%", med)
	}
	return fmt.Sprintf("%.3f%% (%.3f–%.3f%%)", med, s[0], s[len(s)-1])
}
