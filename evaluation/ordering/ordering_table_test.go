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
