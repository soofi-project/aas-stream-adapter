package ordering

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDefects_CleanIsTrueOnlyWhenEveryCounterIsZero(t *testing.T) {
	if !(Defects{ComparablePairs: 10}).Clean() {
		t.Error("a run with no defect counted is not clean")
	}
	for name, d := range map[string]Defects{
		"inversion":  {InvertedPairs: 1},
		"loss":       {Lost: 1},
		"stale":      {Stale: 1},
		"unexpected": {Unexpected: 1},
	} {
		if d.Clean() {
			t.Errorf("%s defect reported as clean", name)
		}
	}
}

func sampleResult() Result {
	return Result{
		Config:      "mongo-kafka",
		Timestamp:   time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC),
		Transport:   TransportKafka,
		SubmodelID:  "urn:submodel:probe",
		ElementPath: "OrderingProbe",
		Gate: CellResult{
			Concurrency: 1, Ops: 100, TruthEvents: 100,
			Arms: []ArmResult{
				{Arm: ArmBasyx, Topic: "ordering-basyx", Schema: SchemaBasyx, Defects: Defects{TruthEvents: 100, ObservedEvents: 100, Matched: 100, ComparablePairs: 4950}},
				{Arm: ArmAdapter, Topic: "ordering-adapter", Schema: SchemaIDTA, Defects: Defects{TruthEvents: 100, ObservedEvents: 100, Matched: 100, ComparablePairs: 4950}},
			},
		},
		Cells: []CellResult{{
			Concurrency: 10, Ops: 500, TruthEvents: 500, Duration: 3 * time.Second,
			Arms: []ArmResult{
				{Arm: ArmBasyx, Topic: "ordering-basyx", Schema: SchemaBasyx,
					Defects: Defects{TruthEvents: 500, ObservedEvents: 500, Matched: 420, ComparablePairs: 87990, InvertedPairs: 1200, InversionRate: 0.01364, Lost: 80, Stale: 80}},
				{Arm: ArmAdapter, Topic: "ordering-adapter", Schema: SchemaIDTA,
					Defects: Defects{TruthEvents: 500, ObservedEvents: 500, Matched: 500, ComparablePairs: 124750}},
			},
		}},
	}
}

func TestWriteResult_RoundTripsThroughJSON(t *testing.T) {
	dir := t.TempDir()

	path, err := WriteResult(dir, sampleResult())
	if err != nil {
		t.Fatalf("WriteResult: %v", err)
	}
	if filepath.Dir(path) != dir {
		t.Errorf("result written to %s, want a file under %s", path, dir)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	var got Result
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got.Config != "mongo-kafka" || got.Transport != TransportKafka {
		t.Errorf("run identity lost: %+v", got)
	}
	if len(got.Cells) != 1 || len(got.Cells[0].Arms) != 2 {
		t.Fatalf("cells lost: %+v", got.Cells)
	}
	if got.Cells[0].Arms[0].Defects.InvertedPairs != 1200 {
		t.Errorf("InvertedPairs = %d, want 1200", got.Cells[0].Arms[0].Defects.InvertedPairs)
	}
	if got.Cells[0].Duration != 3*time.Second {
		t.Errorf("Duration = %v, want 3s", got.Cells[0].Duration)
	}
}

func TestLoadResults_ReadsEveryResultInADirectory(t *testing.T) {
	dir := t.TempDir()
	if _, err := WriteResult(dir, sampleResult()); err != nil {
		t.Fatalf("WriteResult: %v", err)
	}

	results, err := LoadResults(dir)
	if err != nil {
		t.Fatalf("LoadResults: %v", err)
	}
	if len(results) != 1 || results[0].Config != "mongo-kafka" {
		t.Fatalf("results = %+v", results)
	}
}

func TestLoadResults_EmptyDirectoryIsAnError(t *testing.T) {
	if _, err := LoadResults(t.TempDir()); err == nil {
		t.Fatal("expected an error for a directory with no results")
	}
}

func TestRenderReport_ShowsBothArmsWithAllThreeDefectClasses(t *testing.T) {
	md := RenderReport([]Result{sampleResult()})

	for _, want := range []string{
		"ordering-basyx", "ordering-adapter",
		"Inversion", "Lost", "Stale",
		"mongo-kafka",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("report does not mention %q:\n%s", want, md)
		}
	}
}

func TestRenderReport_ReportsTheSanityGateVerdict(t *testing.T) {
	md := RenderReport([]Result{sampleResult()})

	if !strings.Contains(strings.ToLower(md), "gate") {
		t.Errorf("report omits the sanity gate:\n%s", md)
	}
}

func TestRenderReport_FlagsAFailedSanityGate(t *testing.T) {
	// A run whose single-session gate showed defects measured the harness, not
	// the publishers. The report must say so rather than present its numbers
	// as findings.
	r := sampleResult()
	r.Gate.Arms[1].Defects.Lost = 3

	md := RenderReport([]Result{r})

	if !strings.Contains(md, "FAILED") {
		t.Errorf("failed gate not flagged:\n%s", md)
	}
}

func TestRenderReport_NoResultsStillRenders(t *testing.T) {
	if RenderReport(nil) == "" {
		t.Error("empty report rendered as an empty string")
	}
}

// A pipeline sum above the end-to-end p50 is a legitimate outcome — the two
// come from different clocks — and the sentence must not turn it into a
// negative remaining wait and a share above 100%, which is how it shipped once.
func TestRenderSpanCoverage_StraddlingClocksDoNotProduceANegativeRemainder(t *testing.T) {
	got := renderSpanCoverage(1800*time.Microsecond, 1600*time.Microsecond)
	if got == "" {
		t.Fatal("no coverage sentence rendered")
	}
	if strings.Contains(got, "-0.2 ms") || strings.Contains(got, "114%") {
		t.Errorf("negative remainder or impossible share in the coverage sentence: %q", got)
	}
	if strings.Contains(got, "%") {
		t.Errorf("share rendered for a straddling cell (it would exceed 100%%): %q", got)
	}
	if !strings.Contains(got, "no upstream wait left to attribute") {
		t.Errorf("straddling cell not named as such: %q", got)
	}
}

// The unkeyable count is the one join loss that has no other counter to surface
// it, so it must appear when non-zero — and stay out of the way when it is not.
func TestUnkeyableNote_OnlyAppearsWhenThereIsSomethingToReport(t *testing.T) {
	if note := unkeyableNote(0); note != "" {
		t.Errorf("healthy run carries a note: %q", note)
	}
	if note := unkeyableNote(3); !strings.Contains(note, "3") {
		t.Errorf("count missing from the note: %q", note)
	}
}

func TestWriteResultRecordsCampaignCommit(t *testing.T) {
	t.Setenv("CAMPAIGN_COMMIT", "abc1234")
	path, err := WriteResult(t.TempDir(), Result{Config: "c", Timestamp: time.Unix(1, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"adapter_commit": "abc1234"`) {
		t.Fatalf("commit not recorded:\n%s", data)
	}
}

// The defect table gets a Rejected column only where the count was measured:
// the BaSyx arm of an MQTT run shows its number, the adapter arm a dash, and a
// Kafka run keeps its original columns.
func TestDefectTableShowsRejectedOnlyWhereMeasured(t *testing.T) {
	rejected := 93
	mqtt := []CellResult{{Concurrency: 50, TruthEvents: 500, Arms: []ArmResult{
		{Arm: ArmBasyx, Topic: "sm-repository/x", Defects: Defects{ObservedEvents: 407}, RejectedPublishes: &rejected},
		{Arm: ArmAdapter, Topic: "ordering-adapter", Defects: Defects{ObservedEvents: 500}},
	}}}
	got := defectTable(mqtt)
	for _, want := range []string{"| Unexpected | Rejected |", "| 407 |", " 93 |", "| 0 | — |"} {
		if !strings.Contains(got, want) {
			t.Errorf("MQTT table missing %q:\n%s", want, got)
		}
	}
	if kafka := defectTable(sampleResult().Cells); strings.Contains(kafka, "Rejected") {
		t.Errorf("Kafka table has a Rejected column:\n%s", kafka)
	}
}
