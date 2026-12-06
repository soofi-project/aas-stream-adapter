package ordering

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRenderOrderingTable(t *testing.T) {
	mk := func(lost, inv int) Result {
		return Result{Config: "x", Cells: []CellResult{{
			Concurrency: 10, TruthEvents: 500,
			Arms: []ArmResult{
				{Arm: ArmBasyx, Defects: Defects{Lost: lost, InvertedPairs: inv}},
				{Arm: ArmAdapter},
			},
		}}}
	}
	got := RenderOrderingTable([]Result{mk(350, 1), mk(352, 1), mk(351, 1)})
	for _, want := range []string{"| 10 | 500 | 351 (350–352) | 1; 0.000% | 0 |", "3 repeats"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

// A postgres-kafka-outbox run carries BaSyx Go's outbox beside the adapter. The
// outbox orders per submodel only, so its global inversions must not appear as
// baseline inversions, and its loss must not appear as baseline loss.
func TestRenderOrderingTableLeavesTheOutboxOutOfTheBaseline(t *testing.T) {
	mk := func() Result {
		return Result{Config: "postgres-kafka-outbox-pcn", Cells: []CellResult{{
			Concurrency: 10, TruthEvents: 500,
			Arms: []ArmResult{
				{Arm: ArmAdapter},
				{Arm: ArmBasyxOutbox, Defects: Defects{Lost: 3, InvertedPairs: 1671, InversionRate: 0.0033}},
			},
		}}}
	}
	got := RenderOrderingTable([]Result{mk(), mk()})
	for _, want := range []string{"| 10 | 500 | — | —; — | 0 |", "outbox arm is not a baseline"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "1671") || strings.Contains(got, "0.330%") {
		t.Errorf("the outbox's global inversions leaked into the baseline columns:\n%s", got)
	}
}

// A run without the outbox arm keeps the table exactly as before, without the
// note.
func TestRenderOrderingTableNotesTheOutboxOnlyWhenPresent(t *testing.T) {
	got := RenderOrderingTable([]Result{{Config: "x", Cells: []CellResult{{
		Concurrency: 1, TruthEvents: 10,
		Arms: []ArmResult{{Arm: ArmBasyx}, {Arm: ArmAdapter}},
	}}}})
	if strings.Contains(got, "outbox") {
		t.Errorf("note printed without an outbox arm:\n%s", got)
	}
}

// An MQTT run that counted BaSyx' rejected publishes shows them in their own
// column next to the loss, so the part of the loss that is not the re-read is
// visible in the paper table.
func TestRenderOrderingTableShowsRejectedPublishes(t *testing.T) {
	mk := func(lost, rejected int) Result {
		return Result{Config: "mongo-mqtt", Transport: TransportMQTT, Cells: []CellResult{{
			Concurrency: 50, TruthEvents: 500,
			Arms: []ArmResult{
				{Arm: ArmBasyx, Defects: Defects{Lost: lost}, RejectedPublishes: &rejected},
				{Arm: ArmAdapter},
			},
		}}}
	}
	got := RenderOrderingTable([]Result{mk(354, 93), mk(350, 90), mk(360, 95)})
	for _, want := range []string{"| Baseline rejected |", "| 50 | 500 | 354 (350–360) | 93 (90–95) | 0; 0.000% | 0 |"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

// TestRenderOrderingReport renders docs/ordering-results.md: the full
// per-run report for each curated directory followed by the table the paper
// quotes. Skips unless ORDERING_TABLE_IN (comma-separated curated directories,
// one run label each) is set:
//
//	cd evaluation && ORDERING_TABLE_IN=ordering/results/<set1>,ordering/results/<set2> \
//	  ORDERING_TABLE_OUT=docs/ordering-results.md go test ./ordering/ -run TestRenderOrderingReport
func TestRenderOrderingReport(t *testing.T) {
	in := os.Getenv("ORDERING_TABLE_IN")
	if in == "" {
		t.Skip("ORDERING_TABLE_IN unset")
	}
	out := os.Getenv("ORDERING_TABLE_OUT")
	if out == "" {
		out = filepath.Join("..", "docs", "ordering-results.md")
	}
	var sb strings.Builder
	sb.WriteString("# Dual-write loss and ordering: paper table\n\n**Generated — do not hand-edit.** Rendered by `ordering.RenderOrderingTable` via `TestRenderOrderingReport`. The per-run defect tables are in each curated directory's JSONs; `ordering.RenderReport` prints them.\n\n")
	for _, dir := range strings.Split(in, ",") {
		results, err := LoadResults(strings.TrimSpace(dir))
		if err != nil {
			t.Fatalf("load %s: %v", dir, err)
		}
		fmt.Fprintf(&sb, "## %s\n\n", results[0].Config)
		sb.WriteString(RenderOrderingTable(results))
	}
	if err := os.WriteFile(out, []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
