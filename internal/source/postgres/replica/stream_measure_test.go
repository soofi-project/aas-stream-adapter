package replica

import (
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/soofi-project/aas-stream-adapter/internal/measure"
)

// spanRecorder collects every recorded span.
type spanRecorder struct {
	mu    sync.Mutex
	spans []measure.Span
}

func (r *spanRecorder) RecordSpan(s measure.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.spans = append(r.spans, s)
}

// The drain records one drain span per commit this process committed: on
// the commit's first row, from the replica commit instant to the hand-off.
// Further rows of the commit and commits whose instant is not remembered (a
// restart) record none.
func TestDrainRecordsOneDrainSpanPerRememberedCommit(t *testing.T) {
	rows := outboxRows(t, 2, 1) // commit at LSN 100 (2 rows), LSN 200 (1 row)
	committed := time.Now().Add(-time.Second)
	e := &Engine{}
	e.commits.put(rows[0].lsn, committed) // LSN 200 is not remembered
	rec := &spanRecorder{}
	ob := &fakeOutbox{rows: rows}
	s := &StreamSource{
		engine: e, metrics: rec, stream: "s", log: slog.Default(),
		BatchSize: 256, FallbackPoll: time.Hour, readRows: ob.read,
	}
	before := time.Now()
	drainAll(t, s, len(rows))

	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.spans) != 1 {
		t.Fatalf("recorded %d spans, want 1: %+v", len(rec.spans), rec.spans)
	}
	sp := rec.spans[0]
	if sp.Name != measure.SpanDrain || sp.Source != SourceName || sp.CommitID != rows[0].commitID {
		t.Errorf("span = %+v, want a %s span of %s for commit %s", sp, measure.SpanDrain, SourceName, rows[0].commitID)
	}
	if !sp.Begin.Equal(committed) || sp.End.Before(before) {
		t.Errorf("span runs %v → %v, want from the commit instant %v to the hand-off", sp.Begin, sp.End, committed)
	}
}

// The commit-instant memory keeps the most recent commitTimesKept commits and
// forgets the oldest first.
func TestCommitTimesEvictsOldest(t *testing.T) {
	var c commitTimes
	base := time.Unix(1700000000, 0)
	for i := 0; i <= commitTimesKept; i++ { // one more than kept
		c.put(pglogrepl.LSN(i+1), base.Add(time.Duration(i)*time.Second))
	}
	if _, ok := c.get(1); ok {
		t.Error("oldest commit still remembered")
	}
	if got, ok := c.get(2); !ok || !got.Equal(base.Add(time.Second)) {
		t.Errorf("second-oldest = %v, %v; want remembered", got, ok)
	}
	last := pglogrepl.LSN(commitTimesKept + 1)
	if got, ok := c.get(last); !ok || !got.Equal(base.Add(time.Duration(commitTimesKept)*time.Second)) {
		t.Errorf("newest = %v, %v; want remembered", got, ok)
	}
	if len(c.at) != commitTimesKept || len(c.fifo) != commitTimesKept {
		t.Errorf("kept %d entries (fifo %d), want %d", len(c.at), len(c.fifo), commitTimesKept)
	}
}
