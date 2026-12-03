package ordering

import (
	"strings"
	"testing"
	"time"
)

// A docker logs dump with the adapter's drop reports (#294): the 8-byte log
// header, a running report and the final one at Close, each carrying the
// process's cumulative count.
const spanDropLog = "\x01\x00\x00\x00\x00\x00\x00\x7f" +
	`{"time":"2026-12-03T12:00:00Z","level":"INFO","msg":"event span","span":"publish","source":"s","commit_time":"2026-12-03T12:00:00Z","commit_id":"1","duration_ms":1}` + "\n" +
	"\x01\x00\x00\x00\x00\x00\x00\x50" +
	`{"time":"2026-12-03T12:00:01Z","level":"WARN","msg":"event span buffer full, spans dropped","dropped":3,"buffer":16384}` + "\n" +
	`{"time":"2026-12-03T12:00:02Z","level":"WARN","msg":"event span recording finished with drops","dropped":7,"buffer":16384}` + "\n" +
	`{"time":"2026-12-03T12:00:03Z","level":"WARN","msg":"something else","dropped":99}` + "\n"

func TestParseSpanDropsTakesTheHighestReport(t *testing.T) {
	if got := parseSpanDrops([]byte(spanDropLog)); got != 7 {
		t.Errorf("parseSpanDrops = %d, want 7 (the highest drop report, other lines ignored)", got)
	}
	if got := parseSpanDrops([]byte(`{"msg":"event span","span":"publish"}`)); got != 0 {
		t.Errorf("parseSpanDrops without a report = %d, want 0", got)
	}
}

// Any dropped span leaves the cell's decomposition not recorded, with the
// count: a commit missing its publish span would otherwise be joined with
// that phase at zero time and lower the pipeline total.
func TestDecomposeSpansDroppedIsNotRecorded(t *testing.T) {
	instant := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	truth := []TruthEntry{{Value: 1, At: instant, DBTime: instant}}
	spans := []spanLog{{Msg: "event span", Span: string(PhasePublish), CommitTime: instant, DurationMS: 2}}

	stats := DecomposeSpansDropped(truth, spans, 2)
	if stats.Collected || stats.SpansDropped != 2 || !strings.Contains(stats.Err, "2 spans dropped") {
		t.Fatalf("stats = %+v, want not collected with 2 dropped spans named", stats)
	}
	if clean := DecomposeSpansDropped(truth, spans, 0); !clean.Collected || clean.Commits != 1 {
		t.Fatalf("without drops = %+v, want the ordinary decomposition", clean)
	}

	if run := renderRunSpanCell(ArmResult{Arm: ArmAdapter, Spans: &stats}, 10); !strings.Contains(run, "**not recorded**") || !strings.Contains(run, "2 spans dropped") {
		t.Errorf("run report does not name the drop:\n%s", run)
	}

	cell := aggregateSpanCell([]ArmResult{{Arm: ArmAdapter, Spans: &stats}})
	if cell.Collected || cell.SpansDropped != 2 {
		t.Fatalf("aggregate = %+v, want not collected with 2 dropped spans", cell)
	}
	out := renderSpanCell(LatencyCell{Arm: ArmAdapter, Concurrency: 10, Spans: cell})
	if !strings.Contains(out, "**not recorded**") || !strings.Contains(out, "dropped 2 spans") {
		t.Errorf("report does not name the drop:\n%s", out)
	}
}
