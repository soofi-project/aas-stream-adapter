//go:build integration

package replica

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// The drain delivers the outbox in (lsn, seq) order also where an LSN gains a
// hex digit, in its lower half (0/FFFFFF0 -> 0/10000010) and in its upper half
// (F/... -> 10/...), where text order differs from LSN order. Sorted as text,
// a read starts with the rows above such a boundary, and the next read starts
// behind them, so the rows below are never delivered. Each read here is
// smaller than the backlog, and every delivered row is confirmed with the
// deleter running, as in the pipeline.
func TestDrainOrdersAcrossLSNDigitBoundaries(t *testing.T) {
	ctx := context.Background()
	conn := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conn.QueryURI)
	must(t, err)
	t.Cleanup(pool.Close)
	must(t, Provision(ctx, pool))

	lsns := []pglogrepl.LSN{
		0x0FFFFFE0, 0x0FFFFFF0, 0x10000000, 0x10000010,
		0xF_FFFFFFE0, 0xF_FFFFFFF0, 0x10_00000000, 0x10_00000010,
	}
	const perCommit = 3
	var want []string
	for _, lsn := range lsns {
		for seq := 0; seq < perCommit; seq++ {
			payload, err := event.Encode(&event.SubmodelEvent{
				Type:     event.SmCreated,
				Submodel: aastypes.NewSubmodel(fmt.Sprintf("urn:sm:%s:%d", lsn, seq)),
			})
			must(t, err)
			_, err = pool.Exec(ctx, `INSERT INTO `+outboxTable+` (stream, lsn, seq, commit_id, payload)
				VALUES ('s', $1::pg_lsn, $2, $3, $4)`, lsn.String(), seq, lsn.String(), payload)
			must(t, err)
			want = append(want, fmt.Sprintf("%s/%d", lsn, seq))
		}
	}

	for _, batch := range []int{1, 2, 4, 5} {
		t.Run(fmt.Sprintf("batch=%d", batch), func(t *testing.T) {
			got := drainConfirming(ctx, t, pool, batch, len(want))
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("delivered %d rows\n got %v\nwant %v", len(got), got, want)
			}
		})
	}
}

// drainConfirming drains stream "s" from the start with the deleter running,
// confirms every delivered item, and returns the delivered rows as "lsn/seq"
// once n arrived or none arrived for two seconds. The rows are put back
// afterwards, so each subtest drains the same outbox.
func drainConfirming(ctx context.Context, t *testing.T, pool *pgxpool.Pool, batch, n int) []string {
	t.Helper()
	// The deleter removes what is confirmed; keep a copy to restore.
	_, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS outbox_copy AS SELECT * FROM `+outboxTable+` WITH NO DATA`)
	must(t, err)
	_, err = pool.Exec(ctx, `TRUNCATE outbox_copy; INSERT INTO outbox_copy SELECT * FROM `+outboxTable)
	must(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM `+outboxTable+`; INSERT INTO `+outboxTable+` SELECT * FROM outbox_copy`)
		must(t, err)
	})

	s := NewStreamSource(nil, pool, "s", nil, testLogger())
	s.BatchSize = batch
	s.FallbackPoll = 50 * time.Millisecond
	dctx, cancel := context.WithCancel(ctx)
	deleted := make(chan struct{})
	go func() { defer close(deleted); s.deleter(dctx) }()
	out := make(chan mirror.StreamItem)
	done := make(chan error, 1)
	go func() { done <- s.drain(dctx, first, make(chan struct{}), out) }()
	// Both goroutines are gone before the cleanup restores the outbox, so no
	// late delete reaches it.
	stopped := false
	defer func() {
		cancel()
		if !stopped {
			<-done
		}
		<-deleted
	}()

	var got []string
	for len(got) < n {
		select {
		case it := <-out:
			pos, err := decodeCheckpoint(it.Checkpoint)
			must(t, err)
			got = append(got, fmt.Sprintf("%s/%d", pos.lsn, pos.seq))
			// Give the deleter time to act before the next read, as a
			// pipeline that publishes to a broker does.
			s.ConfirmCheckpoint(it.Checkpoint)
			time.Sleep(5 * time.Millisecond)
		case err := <-done:
			stopped = true
			t.Errorf("drain stopped after %d rows: %v", len(got), err)
			return got
		case <-time.After(2 * time.Second):
			return got
		}
	}
	return got
}
