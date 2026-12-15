package matrix

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/segmentio/kafka-go"
)

func TestDivergenceCasesCoverBothDirectionsPlusAControl(t *testing.T) {
	var nativeOnly, cdcOnly, both int
	for _, c := range DivergenceCases {
		switch {
		case c.ExpectNative && !c.ExpectCDC:
			nativeOnly++
		case !c.ExpectNative && c.ExpectCDC:
			cdcOnly++
		case c.ExpectNative && c.ExpectCDC:
			both++
		}
	}
	if nativeOnly == 0 {
		t.Error("no case where only the native observer fires — the divergence would read as a one-way feature gap")
	}
	if cdcOnly == 0 {
		t.Error("no case where only the adapter fires — the divergence would read as a one-way feature gap")
	}
	if both == 0 {
		t.Error("no case where both fire — without a control, a misconfigured native observer looks like a confirmed prediction")
	}
}

func TestDivergenceCaseIDsAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range DivergenceCases {
		if seen[c.ID] {
			t.Errorf("duplicate case id %q", c.ID)
		}
		seen[c.ID] = true
	}
}

func result(c DivergenceCase, nativeCount, cdcCount int) CaseResult {
	return CaseResult{
		Case:   c,
		Native: ObservedEvent{Observer: ObserverNative, Count: nativeCount},
		CDC:    ObservedEvent{Observer: ObserverCDC, Count: cdcCount},
	}
}

func TestConfirmedComparesPresenceNotCount(t *testing.T) {
	c := DivergenceCase{ExpectNative: true, ExpectCDC: false}
	if !result(c, 1, 0).Confirmed() {
		t.Error("1/0 should confirm a true/false prediction")
	}
	// Several native events still confirm "the native observer fires".
	if !result(c, 3, 0).Confirmed() {
		t.Error("3/0 should confirm a true/false prediction — the claim is presence, not count")
	}
	if result(c, 0, 0).Confirmed() {
		t.Error("0/0 must not confirm a prediction that the native observer fires")
	}
	if result(c, 1, 1).Confirmed() {
		t.Error("1/1 must not confirm a prediction that the adapter stays silent")
	}
}

func TestDivergentIsMeasuredNotPredicted(t *testing.T) {
	// A case predicted to diverge that did not: Divergent must follow the
	// observation, otherwise the report would restate its own assumption.
	c := DivergenceCase{ExpectNative: true, ExpectCDC: false}
	if result(c, 1, 1).Divergent() {
		t.Error("both observers fired, so the run did not diverge regardless of the prediction")
	}
	if !result(c, 1, 0).Divergent() {
		t.Error("only the native observer fired — that is a divergence")
	}
	if result(c, 0, 0).Divergent() {
		t.Error("neither fired — that is agreement, not divergence")
	}
}

func TestRenderDivergenceReportFlagsARefutedPrediction(t *testing.T) {
	c := DivergenceCase{ID: "D1", Name: "NoOpWrite", ExpectNative: true, ExpectCDC: false}
	// BaSyx did NOT emit on the no-op: the deduction behind the evaluated claim
	// is wrong and the report has to say so rather than absorb it.
	out := RenderDivergenceReport([]CaseResult{result(c, 0, 0)})
	if !strings.Contains(out, "refutes prediction") {
		t.Errorf("a refuted prediction is not flagged\n---\n%s", out)
	}
}

func TestRenderDivergenceReportShowsKeysForGranularity(t *testing.T) {
	c := DivergenceCase{ID: "D3", Name: "OrdinaryWrite", ExpectNative: true, ExpectCDC: true}
	r := CaseResult{
		Case:   c,
		Native: ObservedEvent{Observer: ObserverNative, Count: 1, Keys: []string{"sm-1"}},
		CDC:    ObservedEvent{Observer: ObserverCDC, Count: 1, Keys: []string{"sm-1/Prop1"}},
	}
	out := RenderDivergenceReport([]CaseResult{r})
	for _, want := range []string{"Granularity", "sm-1/Prop1", "basyx-native", "cdc-adapter"} {
		if !strings.Contains(out, want) {
			t.Errorf("report is missing %q\n---\n%s", want, out)
		}
	}
}

func TestRenderDivergenceReportMarksSilentObserver(t *testing.T) {
	c := DivergenceCase{ID: "D2", Name: "OutOfBandWrite", ExpectNative: false, ExpectCDC: true}
	r := CaseResult{
		Case:   c,
		Native: ObservedEvent{Observer: ObserverNative},
		CDC:    ObservedEvent{Observer: ObserverCDC, Count: 1, Keys: []string{"sm-2"}, Sample: "SmUpdated"},
	}
	out := RenderDivergenceReport([]CaseResult{r})
	if !strings.Contains(out, "no event observed") {
		t.Errorf("a silent observer must be stated explicitly, not omitted\n---\n%s", out)
	}
}

func msg(offset int64, key, value string) kafka.Message {
	return kafka.Message{Offset: offset, Key: []byte(key), Value: []byte(value)}
}

// TestObservedAfterSelectsByOffsetNotPosition is the guard for the way the
// numbers are produced: every drain re-reads its topic from offset 0, so the
// two drains around a mutation can disagree. Selecting by offset has to survive
// that; selecting by position would not.
func TestObservedAfterSelectsByOffsetNotPosition(t *testing.T) {
	// The seed sat at offset 4. The second drain returned one message the first
	// one had missed (offset 3, still the seed's) plus the mutation at 5.
	msgs := []kafka.Message{
		msg(3, "sm-1", `{"a":1}`),
		msg(4, "sm-1", `{"a":2}`),
		msg(5, "sm-1/Prop1", `{"a":3}`),
	}
	got := ObservedAfter(ObserverCDC, msgs, 4)
	if got.Count != 1 {
		t.Fatalf("count = %d, want 1 — only offset 5 is after the watermark", got.Count)
	}
	if len(got.Keys) != 1 || got.Keys[0] != "sm-1/Prop1" {
		t.Errorf("keys = %v, want [sm-1/Prop1]", got.Keys)
	}
	if !strings.Contains(got.Sample, `{"a":3}`) {
		t.Errorf("sample = %q, want the mutation's payload, not an earlier one", got.Sample)
	}
}

func TestObservedAfterWithNoBaselineTakesEverything(t *testing.T) {
	msgs := []kafka.Message{msg(0, "sm-1", "{}")}
	if got := ObservedAfter(ObserverNative, msgs, NoBaseline); got.Count != 1 {
		t.Errorf("count = %d, want 1 — offset 0 must not be excluded by the empty watermark", got.Count)
	}
}

func TestObservedAfterReportsNothingWhenTheDrainOnlyHasOlderMessages(t *testing.T) {
	msgs := []kafka.Message{msg(1, "sm-1", "{}"), msg(2, "sm-1", "{}")}
	got := ObservedAfter(ObserverCDC, msgs, 7)
	if got.Count != 0 {
		t.Errorf("count = %d, want 0", got.Count)
	}
	if got.Keys != nil || got.Sample != "" {
		t.Errorf("a zero-count observation must carry no evidence, got %+v", got)
	}
}

func TestMaxOffsetOfEmptyIsNoBaseline(t *testing.T) {
	if got := MaxOffset(nil); got != NoBaseline {
		t.Errorf("MaxOffset(nil) = %d, want %d", got, NoBaseline)
	}
	if got := MaxOffset([]kafka.Message{msg(2, "k", "v"), msg(9, "k", "v"), msg(5, "k", "v")}); got != 9 {
		t.Errorf("MaxOffset = %d, want 9", got)
	}
}

func TestMessagesAboutMatchesKeyOrValue(t *testing.T) {
	msgs := []kafka.Message{
		msg(0, "sm-1", `{"id":"other"}`),     // key match
		msg(1, "unrelated", `{"id":"sm-1"}`), // value match
		msg(2, "sm-2", `{"id":"sm-2"}`),      // neither
	}
	if got := CountMessagesAbout(msgs, "sm-1"); got != 2 {
		t.Errorf("count = %d, want 2 (one key match, one value match)", got)
	}
	if got := CountMessagesAbout(msgs, "sm-3"); got != 0 {
		t.Errorf("count = %d, want 0", got)
	}
}

// TestSummarizePreservesNumbersAndKeyOrder pins the reason Summarize compacts
// rather than round-tripping through map[string]any: that would reorder keys
// and turn a large integer into 1.78e+18 in a document that backs a reported result.
func TestSummarizePreservesNumbersAndKeyOrder(t *testing.T) {
	raw := `{"zeta": 1, "seq": 1786385872957117300, "alpha": 2}`
	got := Summarize(msg(0, "k", raw))
	if !strings.Contains(got, "1786385872957117300") {
		t.Errorf("large integer was reformatted: %s", got)
	}
	if !strings.Contains(got, `{"zeta":1,"seq":`) {
		t.Errorf("key order was not preserved: %s", got)
	}
}

func TestSummarizeTruncatesOnARuneBoundary(t *testing.T) {
	// 600 two-byte runes: a byte-wise cut at 400 would land mid-rune.
	got := Summarize(msg(0, "k", strings.Repeat("ü", 600)))
	if !utf8.ValidString(got) {
		t.Errorf("truncation produced invalid UTF-8: %q", got)
	}
}

func TestSummarizeNeutralisesBackticks(t *testing.T) {
	got := Summarize(msg(0, "k`ey", "va`lue"))
	// The rendering wraps key and payload in Markdown code spans, which a
	// backtick in the data would terminate early.
	if strings.Count(got, "`") != 4 {
		t.Errorf("backticks in the data leaked into the code spans: %s", got)
	}
}

func TestDedupeSortedRemovesDuplicatesAndSorts(t *testing.T) {
	got := dedupeSorted([]string{"b", "a", "b", "c", "a"})
	want := []string{"a", "b", "c"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestGoOutboxDivergenceCasesHaveOverEmissionAndControl(t *testing.T) {
	var nativeOnly, both int
	for _, c := range GoOutboxDivergenceCases {
		switch {
		case c.ExpectNative && !c.ExpectCDC:
			nativeOnly++
		case c.ExpectNative && c.ExpectCDC:
			both++
		}
	}
	if nativeOnly == 0 {
		t.Error("no case where only the outbox is predicted to fire — the no-op question is not asked")
	}
	if both == 0 {
		t.Error("no control where both fire — a silent outbox would look like a refuted prediction only by luck")
	}
}

func TestGoOutboxDivergenceCaseIDsAreUniqueAndNonPrefixing(t *testing.T) {
	// MessagesAbout matches ids by substring, and case ids are embedded in the
	// submodel ids, so one id must never be a prefix of another — in this
	// catalogue or against the MongoDB one, should both ever run in one report.
	all := append(append([]DivergenceCase{}, DivergenceCases...), GoOutboxDivergenceCases...)
	for i, a := range all {
		for j, b := range all {
			if i != j && strings.HasPrefix(b.ID, a.ID) {
				t.Errorf("case id %q is a prefix of %q", a.ID, b.ID)
			}
		}
	}
}
