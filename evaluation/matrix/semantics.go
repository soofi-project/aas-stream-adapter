// Package matrix — see doc.go for the package overview.
package matrix

import (
	"fmt"
	"sort"
	"strings"
)

// Observer names one of the two event mechanisms under comparison. They answer
// different questions, which is the whole point of the comparison: the
// decorator sits around the repository operation and therefore observes that an
// API call happened, while the adapter reads the oplog and therefore observes
// that persisted state changed.
type Observer string

const (
	// ObserverNative is BaSyx Java's built-in eventing feature, implemented as
	// a decorator around the repository operation — operation-driven.
	ObserverNative Observer = "basyx-native"
	// ObserverCDC is this adapter, reading the MongoDB oplog — state-driven.
	ObserverCDC Observer = "cdc-adapter"
)

// DivergenceCase is one mutation applied identically to a stack carrying both
// observers, together with what each observer is expected to see.
//
// The expectations are predictions the run either confirms or refutes. A
// refutation is a result, not a test bug: if BaSyx turns out not to emit on a
// no-op the deduction behind the paper's claim is wrong and has to be recorded
// as prominently as a confirmation would be.
type DivergenceCase struct {
	ID          string
	Name        string
	Description string
	// Mechanism explains why the two are predicted to differ, in terms of what
	// each one can observe at all.
	Mechanism string
	// ExpectNative and ExpectCDC are the predicted presence of an event.
	ExpectNative bool
	ExpectCDC    bool
}

// DivergenceCases is the catalogue the semantics comparison runs. It is
// deliberately narrow: two cases that isolate the divergence in each direction,
// plus one control where both observers must fire. Without the control, a run
// where the native observer is silently misconfigured would look exactly like a
// run that confirmed the no-op prediction.
var DivergenceCases = []DivergenceCase{
	{
		ID:          "D1",
		Name:        "NoOpWrite",
		Description: "PATCH an element with the value it already has, over the REST API.",
		Mechanism: "The decorator sees a repository operation and publishes; it cannot ask " +
			"the database whether anything changed. MongoDB writes no oplog entry for a " +
			"byte-identical document, so no change event reaches the adapter at all.",
		ExpectNative: true,
		ExpectCDC:    false,
	},
	{
		ID:          "D2",
		Name:        "OutOfBandWrite",
		Description: "Update the submodel document directly in MongoDB, bypassing the REST API.",
		Mechanism: "No repository operation happens, so an application-layer decorator is " +
			"blind to this by construction. The oplog records the write like any other, " +
			"so the adapter emits.",
		ExpectNative: false,
		ExpectCDC:    true,
	},
	{
		ID:          "D3",
		Name:        "OrdinaryWrite",
		Description: "PATCH an element with a genuinely new value, over the REST API.",
		Mechanism: "Both observers see this one: there is an API call and there is a " +
			"persisted state change. It is the control that proves both observers were " +
			"live during the run, and the place where granularity can be compared.",
		ExpectNative: true,
		ExpectCDC:    true,
	},
}

// ObservedEvent is the raw evidence for one observer in one case: how many
// events landed on that observer's topic about the mutated submodel, and a
// sample of them. The acceptance criteria ask for the evidence, not only the
// boolean, so the sample is carried into the report.
type ObservedEvent struct {
	Observer Observer
	Count    int
	// Keys are the message keys seen, deduplicated and sorted, so the report
	// can show granularity: a key naming an element means element-level
	// eventing, a bare submodel id means whole-entity.
	Keys []string
	// Sample is a truncated rendering of one payload, for the finding's raw
	// evidence. Empty when nothing was observed.
	Sample string
}

// CaseResult pairs a case with what each observer actually did.
type CaseResult struct {
	Case   DivergenceCase
	Native ObservedEvent
	CDC    ObservedEvent
}

// Confirmed reports whether both observers behaved as the case predicted.
// Presence is compared, not counts: the prediction is about whether an event
// exists at all, and the count is reported separately as evidence.
func (r CaseResult) Confirmed() bool {
	return (r.Native.Count > 0) == r.Case.ExpectNative && (r.CDC.Count > 0) == r.Case.ExpectCDC
}

// Divergent reports whether the two observers disagreed about this mutation —
// one emitted and the other did not. This is the quantity the paper claims, so
// it is derived from what was measured rather than from the prediction.
func (r CaseResult) Divergent() bool {
	return (r.Native.Count > 0) != (r.CDC.Count > 0)
}

// dedupeSorted returns the unique values of in, sorted, so a key list is stable
// enough to appear in a committed report.
func dedupeSorted(in []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(in))
	for _, v := range in {
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// RenderDivergenceReport renders the measured comparison as Markdown, for the
// finding under docs/knowledge/findings/idta/. Predictions are shown next to
// observations so a refuted case is visible as such instead of quietly
// reshaping the claim.
func RenderDivergenceReport(results []CaseResult) string {
	var sb strings.Builder

	sb.WriteString("## Measured\n\n")
	sb.WriteString("One stack, both event mechanisms live at once on separate topics, ")
	sb.WriteString("so each row is the *same* mutation seen by both observers rather than ")
	sb.WriteString("two separate runs.\n\n")
	sb.WriteString("| Case | Mutation | BaSyx native | CDC adapter | Diverges | Matches prediction |\n")
	sb.WriteString("|---|---|---|---|---|---|\n")
	for _, r := range results {
		fmt.Fprintf(&sb, "| %s %s | %s | %s | %s | %s | %s |\n",
			r.Case.ID, r.Case.Name, r.Case.Description,
			renderObserved(r.Native, r.Case.ExpectNative),
			renderObserved(r.CDC, r.Case.ExpectCDC),
			yesNo(r.Divergent()),
			yesNo(r.Confirmed()))
	}
	sb.WriteString("\n")

	sb.WriteString("### Granularity\n\n")
	sb.WriteString("Where both observers fire, the comparison is not a boolean — the keys ")
	sb.WriteString("show what each one addresses.\n\n")
	sb.WriteString("| Case | Observer | Events | Keys |\n|---|---|---:|---|\n")
	for _, r := range results {
		for _, o := range []ObservedEvent{r.Native, r.CDC} {
			keys := "—"
			if len(o.Keys) > 0 {
				keys = "`" + strings.Join(o.Keys, "`, `") + "`"
			}
			fmt.Fprintf(&sb, "| %s | %s | %d | %s |\n", r.Case.ID, o.Observer, o.Count, keys)
		}
	}
	sb.WriteString("\n")

	sb.WriteString("### Raw evidence\n\n")
	for _, r := range results {
		fmt.Fprintf(&sb, "**%s %s** — %s\n\n", r.Case.ID, r.Case.Name, r.Case.Mechanism)
		for _, o := range []ObservedEvent{r.Native, r.CDC} {
			if o.Sample == "" {
				fmt.Fprintf(&sb, "- `%s`: no event observed\n", o.Observer)
				continue
			}
			fmt.Fprintf(&sb, "- `%s`: %s\n", o.Observer, o.Sample)
		}
		sb.WriteString("\n")
	}
	return sb.String()
}

func renderObserved(o ObservedEvent, predicted bool) string {
	got := "no event"
	if o.Count > 0 {
		got = fmt.Sprintf("%d event(s)", o.Count)
	}
	if (o.Count > 0) == predicted {
		return got
	}
	return got + " (**refutes prediction**)"
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}
