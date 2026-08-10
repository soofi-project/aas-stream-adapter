package matrix

import (
	"strings"
	"testing"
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
	// BaSyx did NOT emit on the no-op: the deduction behind the paper's claim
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

func TestDedupeSortedIsStable(t *testing.T) {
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
