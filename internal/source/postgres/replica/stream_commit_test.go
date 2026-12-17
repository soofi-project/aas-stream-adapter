package replica

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// fakeOutbox serves rows in (lsn, seq) order like the outbox query.
type fakeOutbox struct {
	mu    sync.Mutex
	rows  []outboxRow
	reads []int // the limit of every read
	err   error // returned by every read when set
}

func (f *fakeOutbox) append(rows ...outboxRow) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows = append(f.rows, rows...)
}

func (f *fakeOutbox) read(_ context.Context, pos position, limit int) ([]outboxRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, limit)
	if f.err != nil {
		return nil, f.err
	}
	var out []outboxRow
	for _, r := range f.rows {
		if r.lsn < pos.lsn || (r.lsn == pos.lsn && r.seq <= pos.seq) {
			continue
		}
		if len(out) == limit {
			break
		}
		out = append(out, r)
	}
	return out, nil
}

func outboxRows(t *testing.T, commits ...int) []outboxRow {
	t.Helper()
	var rows []outboxRow
	for i, n := range commits {
		lsn := pglogrepl.LSN(100 * (i + 1))
		for seq := 0; seq < n; seq++ {
			payload, err := event.Encode(&event.SubmodelEvent{
				Type:     event.SmUpdated,
				Submodel: aastypes.NewSubmodel(fmt.Sprintf("urn:sm:%d-%d", i, seq)),
			})
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			rows = append(rows, outboxRow{lsn: lsn, seq: int32(seq), commitID: lsn.String(), payload: payload})
		}
	}
	return rows
}

// drainAll runs the drain until it delivered n items and returns them.
func drainAll(t *testing.T, s *StreamSource, n int) []mirror.StreamItem {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan mirror.StreamItem)
	done := make(chan error, 1)
	go func() { done <- s.drain(ctx, first, make(chan struct{}), out) }()
	var items []mirror.StreamItem
	for len(items) < n {
		select {
		case it := <-out:
			items = append(items, it)
		case err := <-done:
			t.Fatalf("drain returned after %d items: %v", len(items), err)
		case <-time.After(5 * time.Second):
			t.Fatalf("drain delivered %d items, want %d", len(items), n)
		}
	}
	cancel()
	<-done
	return items
}

// MoreInCommit is true on every row of a commit but its last, also when a
// batch boundary falls inside the commit, so the bridge's watermarks advance
// once per commit and only after the whole commit was delivered.
func TestDrainMarksCommitBoundaries(t *testing.T) {
	// Commits of 3, 1 and 2 rows.
	want := []bool{true, true, false, false, true, false}
	for _, batch := range []int{1, 2, 3, 4, 6, 256} {
		t.Run(fmt.Sprintf("batch=%d", batch), func(t *testing.T) {
			ob := &fakeOutbox{rows: outboxRows(t, 3, 1, 2)}
			s := &StreamSource{
				stream: "s", log: slog.Default(), BatchSize: batch,
				FallbackPoll: time.Hour, readRows: ob.read,
			}
			items := drainAll(t, s, len(want))
			for i, it := range items {
				if it.MoreInCommit != want[i] {
					t.Errorf("item %d (commit %s): MoreInCommit = %v, want %v", i, it.CommitID, it.MoreInCommit, want[i])
				}
			}
			for _, limit := range ob.reads {
				if limit != batch+1 {
					t.Errorf("read limit = %d, want BatchSize+1 = %d", limit, batch+1)
				}
			}
		})
	}
}

// The look-ahead row of a full batch is delivered by the next read, exactly
// once and in order.
func TestDrainDeliversLookAheadRowOnce(t *testing.T) {
	ob := &fakeOutbox{rows: outboxRows(t, 3, 1, 2)}
	s := &StreamSource{stream: "s", log: slog.Default(), BatchSize: 2, FallbackPoll: time.Hour, readRows: ob.read}
	items := drainAll(t, s, len(ob.rows))
	for i, it := range items {
		want := EncodeCheckpoint(ob.rows[i].lsn, ob.rows[i].seq, 0)
		if string(it.Checkpoint) != string(want) {
			t.Fatalf("item %d checkpoint = %x, want %x", i, it.Checkpoint, want)
		}
	}
}

// startDrain runs the drain in the background and returns its output and
// result channels.
func startDrain(ctx context.Context, s *StreamSource, wake <-chan struct{}) (<-chan mirror.StreamItem, <-chan error) {
	out := make(chan mirror.StreamItem)
	done := make(chan error, 1)
	go func() { done <- s.drain(ctx, first, wake, out) }()
	return out, done
}

func receive(t *testing.T, out <-chan mirror.StreamItem, done <-chan error, within time.Duration) mirror.StreamItem {
	t.Helper()
	select {
	case it := <-out:
		return it
	case err := <-done:
		t.Fatalf("drain returned: %v", err)
	case <-time.After(within):
		t.Fatalf("no item within %v", within)
	}
	return mirror.StreamItem{}
}

// A row whose payload does not decode halts the drain with an error. It is
// not skipped: no item for it or any later row is delivered, so the pipeline
// cannot store a checkpoint past it.
func TestDrainHaltsOnUndecodableRow(t *testing.T) {
	rows := outboxRows(t, 2, 1)
	rows[1].payload = []byte("{not json")
	ob := &fakeOutbox{rows: rows}
	s := &StreamSource{stream: "s", log: slog.Default(), BatchSize: 256, FallbackPoll: time.Hour, readRows: ob.read}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out, done := startDrain(ctx, s, make(chan struct{}))

	got := receive(t, out, done, 5*time.Second)
	if string(got.Checkpoint) != string(EncodeCheckpoint(rows[0].lsn, rows[0].seq, 0)) {
		t.Fatalf("first item checkpoint = %x, want row 0", got.Checkpoint)
	}
	select {
	case it := <-out:
		t.Fatalf("drain delivered %+v after the undecodable row", it)
	case err := <-done:
		if err == nil {
			t.Fatal("drain returned nil, want a decode error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not halt on the undecodable row")
	}
}

// A failing read ends the drain with that error.
func TestDrainReturnsReadError(t *testing.T) {
	boom := errors.New("boom")
	ob := &fakeOutbox{err: boom}
	s := &StreamSource{stream: "s", log: slog.Default(), BatchSize: 256, FallbackPoll: time.Hour, readRows: ob.read}
	_, done := startDrain(context.Background(), s, make(chan struct{}))
	select {
	case err := <-done:
		if !errors.Is(err, boom) {
			t.Fatalf("drain = %v, want %v", err, boom)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not return on a read error")
	}
}

// Rows committed after the drain went idle arrive on the fallback poll even
// when no wake-up comes, with their commit boundaries intact.
func TestDrainFallbackPollWithoutWake(t *testing.T) {
	ob := &fakeOutbox{}
	s := &StreamSource{stream: "s", log: slog.Default(), BatchSize: 256, FallbackPoll: 20 * time.Millisecond, readRows: ob.read}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out, done := startDrain(ctx, s, make(chan struct{})) // never woken

	time.Sleep(50 * time.Millisecond)
	ob.append(outboxRows(t, 2)...)
	a := receive(t, out, done, 5*time.Second)
	b := receive(t, out, done, 5*time.Second)
	if !a.MoreInCommit || b.MoreInCommit {
		t.Fatalf("MoreInCommit = %v, %v, want true, false", a.MoreInCommit, b.MoreInCommit)
	}
}

// A wake-up delivers new rows at once, long before the fallback poll.
func TestDrainWakeDeliversBeforeFallbackPoll(t *testing.T) {
	ob := &fakeOutbox{}
	s := &StreamSource{stream: "s", log: slog.Default(), BatchSize: 256, FallbackPoll: time.Hour, readRows: ob.read}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wake := make(chan struct{}, 1)
	out, done := startDrain(ctx, s, wake)

	time.Sleep(50 * time.Millisecond)
	ob.append(outboxRows(t, 1)...)
	wake <- struct{}{}
	if it := receive(t, out, done, 5*time.Second); it.MoreInCommit {
		t.Fatalf("single-row commit has MoreInCommit")
	}
}

// The drain hands each row's ChangesRegistrations mark on as the item's.
func TestDrainCarriesRegistrationMark(t *testing.T) {
	rows := outboxRows(t, 2, 1)
	rows[0].changesRegistrations, rows[1].changesRegistrations = true, true
	ob := &fakeOutbox{rows: rows}
	s := &StreamSource{stream: "s", log: slog.Default(), BatchSize: 256, FallbackPoll: time.Hour, readRows: ob.read}
	items := drainAll(t, s, 3)
	for i, want := range []bool{true, true, false} {
		if items[i].ChangesRegistrations != want {
			t.Errorf("item %d: ChangesRegistrations = %v, want %v", i, items[i].ChangesRegistrations, want)
		}
	}
}

// A read that is not in (lsn, seq) order stops the drain with an error before
// any of its rows is delivered: a delivered later row would let the deleter
// remove the earlier ones. The look-ahead row counts too.
func TestDrainRefusesReadOutOfOrder(t *testing.T) {
	rows := outboxRows(t, 2, 1, 1) // (100,0) (100,1) (200,0) (300,0)
	cases := map[string]struct {
		batch int
		read  []outboxRow
	}{
		"earlier lsn":          {256, []outboxRow{rows[2], rows[0], rows[3]}},
		"lower seq, same lsn":  {256, []outboxRow{rows[1], rows[0]}},
		"same row twice":       {256, []outboxRow{rows[0], rows[0]}},
		"look-ahead row":       {2, []outboxRow{rows[0], rows[2], rows[1]}},
		"first row before pos": {256, []outboxRow{rows[0]}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := &StreamSource{
				stream: "s", log: slog.Default(), BatchSize: c.batch, FallbackPoll: time.Hour,
				readRows: func(context.Context, position, int) ([]outboxRow, error) { return c.read, nil },
			}
			start := first
			if name == "first row before pos" {
				start = position{lsn: rows[2].lsn, seq: 0}
			}
			// Without the check the drain waits for the next wake-up instead.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			out := make(chan mirror.StreamItem, len(c.read))
			err := s.drain(ctx, start, make(chan struct{}), out)
			close(out)
			if err == nil || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("drain returned %v, want an error for the read out of order", err)
			}
			for it := range out {
				t.Errorf("delivered %s, want nothing from a read out of order", it.CommitID)
			}
		})
	}
}
