// Package matrix — see doc.go for the package overview.
package matrix

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/segmentio/kafka-go"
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
	// ObserverCDC is this adapter, reading the MongoDB oplog or the PostgreSQL
	// WAL — state-driven.
	ObserverCDC Observer = "cdc-adapter"
	// ObserverGoOutbox is BaSyx Go's event outbox. The server writes its rows
	// in the model transaction, from the repository's history path, so it sees
	// that a repository operation happened, not whether stored content changed.
	ObserverGoOutbox Observer = "basyx-go-outbox"
)

// DivergenceCase is one mutation applied identically to a stack carrying both
// observers, together with what each observer is expected to see.
//
// The expectations are predictions the run either confirms or refutes. A
// refutation is a result, not a test bug: if BaSyx turns out not to emit on a
// no-op the deduction behind the evaluated claim is wrong and has to be recorded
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

// GoOutboxDivergenceCases is the catalogue for BaSyx Go v1.1.6 with its
// outbox enabled, against the adapter on PostgreSQL. It asks one question of
// the outbox: is it operation-driven like BaSyx Java's eventing, or does it
// report only stored changes like the adapter?
//
// The prediction for the no-op case comes from reading BaSyx Go v1.1.6, not
// from a run. The server marks a mutation "acknowledged", which the event sink
// skips, only for a shell PUT whose reconciliation plan changed nothing
// (internal/aasrepository/persistence/aas_database.go). The value PATCH
// (UpdateSubmodelElementValueOnly) hands its mutation to the sink as an update,
// through history.AppendMutatedVersionTx, which compares no snapshots whether
// history is on or off. A refutation is a result, as for DivergenceCases.
//
// There is no out-of-band case: writing BaSyx Go's relational schema by hand
// would test the hand-written SQL rather than the server. The control proves
// that both observers were live and that one ordinary PATCH yields exactly one
// outbox event, which the no-op case relies on.
var GoOutboxDivergenceCases = []DivergenceCase{
	{
		ID:          "G1",
		Name:        "NoOpWrite",
		Description: "PATCH an element's $value with the value it already has, over the REST API (S7).",
		Mechanism: "Predicted from the v1.1.6 code: the element PATCH hands its mutation " +
			"to the outbox without comparing old and new snapshots. The WAL carries the " +
			"unconditional UPDATE, but the adapter compares it with its replica and derives " +
			"no event.",
		ExpectNative: true,
		ExpectCDC:    false,
	},
	{
		ID:          "G2",
		Name:        "OrdinaryWrite",
		Description: "PATCH an element's $value with a genuinely new value, over the REST API.",
		Mechanism: "Both observers see this one: there is an API call and a stored change. " +
			"It is the control that proves both observers were live.",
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
// one emitted and the other did not. This is the quantity the evaluation claims, so
// it is derived from what was measured rather than from the prediction.
func (r CaseResult) Divergent() bool {
	return (r.Native.Count > 0) != (r.CDC.Count > 0)
}

// NoBaseline is the watermark to pass to ObservedAfter when nothing was on the
// topic about this entity before the mutation. Kafka offsets are non-negative,
// so it admits every message.
const NoBaseline int64 = -1

// maxKeyCount caps how many distinct keys the report lists per observer. A case
// that emitted many element-level events would otherwise produce an unbounded
// table cell in a committed document.
const maxKeyCount = 12

// MessagesAbout filters to the messages mentioning entityID, preserving topic
// order. Both observers carry the id — the adapter in the key (possibly with an
// element path appended), BaSyx at least in the payload — so key and value are
// both checked.
//
// The match is a substring test, which is only safe because no id used in a run
// is a prefix of another: ids are "<base>-<case>-<nanos>" and the barrier ids
// insert "barrier-" before the case, so the trailing separator after the case
// name blocks any overlap. A future case id that extends an existing one (a
// "D1a" beside "D1") would silently over-count, so keep case ids mutually
// non-prefixing.
func MessagesAbout(msgs []kafka.Message, entityID string) []kafka.Message {
	var out []kafka.Message
	for _, m := range msgs {
		if strings.Contains(string(m.Key), entityID) || strings.Contains(string(m.Value), entityID) {
			out = append(out, m)
		}
	}
	return out
}

// CountMessagesAbout is MessagesAbout's length.
func CountMessagesAbout(msgs []kafka.Message, entityID string) int {
	return len(MessagesAbout(msgs, entityID))
}

// MaxOffset returns the highest offset in msgs, or NoBaseline when msgs is
// empty. This is the watermark separating what a mutation produced from what
// was already there.
func MaxOffset(msgs []kafka.Message) int64 {
	high := NoBaseline
	for _, m := range msgs {
		if m.Offset > high {
			high = m.Offset
		}
	}
	return high
}

// ObservedAfter builds one observer's evidence from the messages that arrived
// strictly after the watermark.
//
// Selecting by offset rather than by position matters: every drain re-reads the
// topic from offset 0, so a "count before, subtract after" scheme silently
// mislabels evidence whenever the two drains disagree — a seed event that
// landed late would be attributed to the mutation and reported as its payload.
// Offsets identify the messages themselves, so the two drains need not agree.
func ObservedAfter(o Observer, msgs []kafka.Message, after int64) ObservedEvent {
	post := make([]kafka.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.Offset > after {
			post = append(post, m)
		}
	}
	ev := ObservedEvent{Observer: o, Count: len(post)}
	if len(post) == 0 {
		return ev
	}
	keys := make([]string, 0, len(post))
	for _, m := range post {
		keys = append(keys, string(m.Key))
	}
	ev.Keys = dedupeSorted(keys)
	if len(ev.Keys) > maxKeyCount {
		extra := len(ev.Keys) - maxKeyCount
		ev.Keys = append(ev.Keys[:maxKeyCount:maxKeyCount], fmt.Sprintf("… +%d more", extra))
	}
	ev.Sample = Summarize(post[0])
	return ev
}

// Summarize renders a message compactly enough to sit in a committed report
// while still showing what the observer actually said.
//
// The payload is compacted, not re-marshalled: a decode/encode round trip
// through map[string]any reorders keys and turns every number into a float64,
// so a large integer would appear in a result artifact as 1.786e+18. This is
// primary evidence — it gets whitespace removed and nothing else.
func Summarize(m kafka.Message) string {
	const max = 400
	body := string(m.Value)
	var buf bytes.Buffer
	if err := json.Compact(&buf, m.Value); err == nil {
		body = buf.String()
	}
	if len(body) > max {
		// Cut on a rune boundary — a split multi-byte rune would put U+FFFD
		// into the committed report.
		cut := max
		for cut > 0 && !utf8.RuneStart(body[cut]) {
			cut--
		}
		body = body[:cut] + "…"
	}
	// A backtick in the payload would end the Markdown code span early.
	body = strings.ReplaceAll(body, "`", "'")
	key := strings.ReplaceAll(string(m.Key), "`", "'")
	return fmt.Sprintf("key `%s`, payload `%s`", key, body)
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

// RenderDivergenceReport renders the measured comparison as Markdown.
// Predictions are shown next to observations so a refuted case is visible as
// such instead of quietly reshaping the claim.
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
