package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SeedConfig describes one cold start of the replica.
type SeedConfig struct {
	// PrimaryReplURI is a replication=database DSN of the primary. The seed
	// creates the slot over it and keeps it open, idle, until the copy is
	// done: the exported snapshot lives exactly as long as that connection
	// issues no other command.
	PrimaryReplURI string
	// Primary is a query pool on the primary; the copy workers import the
	// snapshot on its connections.
	Primary *pgxpool.Pool
	// Replica is the replica pool from OpenPool.
	Replica *pgxpool.Pool
	// SlotName is the slot to create. It must not exist.
	SlotName string
	// Tables are the tables to copy, normally PublishedTables.
	Tables []string
	// Workers bounds the parallel COPY streams and index builds. Values below
	// 1 mean 1.
	Workers int
	Logger  *slog.Logger
}

// SeedResult reports what one seed cost. The durations are the numbers the
// campaign plan depends on: every evaluation arm start pays a full seed.
type SeedResult struct {
	// ConsistentPoint is the slot's consistent point: the replica holds the
	// primary's state as of exactly this LSN, and streaming resumes from it.
	ConsistentPoint pglogrepl.LSN
	Tables          int
	Indexes         int
	CopyDuration    time.Duration
	IndexDuration   time.Duration
	AnalyzeDuration time.Duration
	Total           time.Duration
	// ReplicaBytes is pg_database_size of the replica after the seed.
	ReplicaBytes int64
}

// Seed brings an empty or stale replica to a consistent copy of the primary
// and creates the slot that continues from that copy, with no gap and no
// overlap between the two:
//
//  1. CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT returns the slot's
//     consistent point and a snapshot that sees exactly the commits before it.
//  2. Every table is copied under that snapshot (COPY … TO STDOUT on the
//     primary, piped into COPY … FROM STDIN on the replica), into tables whose
//     secondary indexes were dropped first; the indexes are rebuilt after.
//  3. adapter_replica_state is set to the consistent point.
//
// Overlap is what the earlier identity seed had (anchor an LSN, scan live,
// tolerate re-applying what the stream later delivers). For identity that is
// harmless; for content it reproduces the read-back defect inside the seed
// window. The exported snapshot removes the window.
//
// Seed does not decide whether seeding is allowed; Prepare does.
func Seed(ctx context.Context, cfg SeedConfig) (SeedResult, error) {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	workers := max(cfg.Workers, 1)
	start := time.Now()
	var res SeedResult
	res.Tables = len(cfg.Tables)

	if err := dropSecondaryIndexes(ctx, cfg.Replica, cfg.Tables); err != nil {
		return res, err
	}
	if err := truncateAll(ctx, cfg.Replica, cfg.Tables); err != nil {
		return res, err
	}

	replConn, err := pgconn.Connect(ctx, cfg.PrimaryReplURI)
	if err != nil {
		return res, fmt.Errorf("replica: seed: replication connect: %w", err)
	}
	defer replConn.Close(context.Background())

	slot, err := pglogrepl.CreateReplicationSlot(ctx, replConn, cfg.SlotName, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{
			Mode:           pglogrepl.LogicalReplication,
			SnapshotAction: "EXPORT_SNAPSHOT",
		})
	if err != nil {
		return res, fmt.Errorf("replica: seed: create slot %q: %w", cfg.SlotName, err)
	}
	res.ConsistentPoint, err = pglogrepl.ParseLSN(slot.ConsistentPoint)
	if err != nil {
		return res, fmt.Errorf("replica: seed: parse consistent point %q: %w", slot.ConsistentPoint, err)
	}
	log.Info("replica: slot created, copying under its exported snapshot",
		"slot", cfg.SlotName, "consistent_point", res.ConsistentPoint, "snapshot", slot.SnapshotName,
		"tables", len(cfg.Tables), "workers", workers)

	copyStart := time.Now()
	if err := copyTables(ctx, cfg, slot.SnapshotName, workers, log); err != nil {
		return res, err
	}
	res.CopyDuration = time.Since(copyStart)
	// The snapshot is no longer needed; closing the replication connection
	// releases it. The slot itself is persistent and stays.
	_ = replConn.Close(ctx)

	idxStart := time.Now()
	n, err := rebuildIndexes(ctx, cfg.Replica, workers, log)
	if err != nil {
		return res, err
	}
	res.Indexes = n
	res.IndexDuration = time.Since(idxStart)

	anStart := time.Now()
	if _, err := cfg.Replica.Exec(ctx, "ANALYZE "+quoteList(cfg.Tables)); err != nil {
		return res, fmt.Errorf("replica: seed: analyze: %w", err)
	}
	res.AnalyzeDuration = time.Since(anStart)

	tx, err := cfg.Replica.Begin(ctx)
	if err != nil {
		return res, fmt.Errorf("replica: seed: begin state write: %w", err)
	}
	defer tx.Rollback(context.Background())
	if err := writeState(ctx, tx, res.ConsistentPoint); err != nil {
		return res, err
	}
	if err := tx.Commit(ctx); err != nil {
		return res, fmt.Errorf("replica: seed: commit state: %w", err)
	}

	if err := cfg.Replica.QueryRow(ctx, `SELECT pg_database_size(current_database())`).Scan(&res.ReplicaBytes); err != nil {
		return res, fmt.Errorf("replica: seed: database size: %w", err)
	}
	res.Total = time.Since(start)
	log.Info("replica seeded",
		"consistent_point", res.ConsistentPoint,
		"copy", res.CopyDuration, "indexes", res.Indexes, "index_build", res.IndexDuration,
		"analyze", res.AnalyzeDuration, "total", res.Total, "replica_bytes", res.ReplicaBytes)
	return res, nil
}

// dropSecondaryIndexes saves and drops every index on tables that does not
// back a constraint. Primary keys and unique constraints stay: the copy does
// not need them, but dropping a constraint would change the schema the
// configuration service owns.
//
// Definitions already saved by an earlier, interrupted seed are kept, not
// overwritten: by then their indexes are gone from the catalogue and only the
// saved row still knows them.
func dropSecondaryIndexes(ctx context.Context, pool *pgxpool.Pool, tables []string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("replica: seed: begin index drop: %w", err)
	}
	defer tx.Rollback(context.Background())

	rows, err := tx.Query(ctx, `
		SELECT i.relname, t.relname, pg_get_indexdef(i.oid)
		FROM pg_index x
		JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = 'public'
		  AND t.relname = ANY($1)
		  AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = x.indexrelid)`, tables)
	if err != nil {
		return fmt.Errorf("replica: seed: list secondary indexes: %w", err)
	}
	type idx struct{ name, table, def string }
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (idx, error) {
		var i idx
		err := r.Scan(&i.name, &i.table, &i.def)
		return i, err
	})
	if err != nil {
		return fmt.Errorf("replica: seed: list secondary indexes: %w", err)
	}
	for _, i := range list {
		if _, err := tx.Exec(ctx, `
			INSERT INTO `+seedIndexTable+` (index_name, table_name, definition) VALUES ($1, $2, $3)
			ON CONFLICT (index_name) DO NOTHING`, i.name, i.table, i.def); err != nil {
			return fmt.Errorf("replica: seed: save index %s: %w", i.name, err)
		}
		if _, err := tx.Exec(ctx, "DROP INDEX "+pgx.Identifier{i.name}.Sanitize()); err != nil {
			return fmt.Errorf("replica: seed: drop index %s: %w", i.name, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("replica: seed: commit index drop: %w", err)
	}
	return nil
}

// truncateAll empties every copied table and forgets the replica's position
// in one statement. Truncating them together is what lets the foreign keys
// between them stand without CASCADE.
func truncateAll(ctx context.Context, pool *pgxpool.Pool, tables []string) error {
	if _, err := pool.Exec(ctx, "TRUNCATE "+quoteList(tables)+"; DELETE FROM "+stateTable); err != nil {
		return fmt.Errorf("replica: seed: truncate replica tables: %w", err)
	}
	return nil
}

// copyTables copies every table under the exported snapshot, the largest
// first, on up to workers parallel streams. Each worker opens one primary
// transaction, imports the snapshot once, and copies the tables it takes from
// the queue inside it: all of them then see the same state.
func copyTables(ctx context.Context, cfg SeedConfig, snapshot string, workers int, log *slog.Logger) error {
	order, err := largestFirst(ctx, cfg.Primary, cfg.Tables)
	if err != nil {
		return err
	}
	queue := make(chan string, len(order))
	for _, t := range order {
		queue <- t
	}
	close(queue)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
	}
	for range min(workers, len(order)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := copyWorker(ctx, cfg, snapshot, queue, log); err != nil {
				fail(err)
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func copyWorker(ctx context.Context, cfg SeedConfig, snapshot string, queue <-chan string, log *slog.Logger) error {
	src, err := cfg.Primary.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("replica: seed: acquire primary connection: %w", err)
	}
	defer src.Release()
	srcTx, err := src.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return fmt.Errorf("replica: seed: begin snapshot transaction: %w", err)
	}
	defer srcTx.Rollback(context.Background())
	if _, err := srcTx.Exec(ctx, "SET TRANSACTION SNAPSHOT '"+strings.ReplaceAll(snapshot, "'", "''")+"'"); err != nil {
		return fmt.Errorf("replica: seed: import snapshot %s: %w", snapshot, err)
	}

	dst, err := cfg.Replica.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("replica: seed: acquire replica connection: %w", err)
	}
	defer dst.Release()

	for table := range queue {
		if err := ctx.Err(); err != nil {
			return err
		}
		t0 := time.Now()
		rows, err := copyTable(ctx, srcTx.Conn().PgConn(), dst.Conn().PgConn(), dst.Conn(), table)
		if err != nil {
			return err
		}
		log.Debug("replica: table copied", "table", table, "rows", rows, "took", time.Since(t0))
	}
	return srcTx.Commit(ctx)
}

// copyTable streams one table in binary COPY format from src to dst. The
// column list is the replica's, in its order, so a column order that differs
// between the two databases (same schema version, different history of
// ALTERs) cannot shift values into the wrong columns.
func copyTable(ctx context.Context, src, dst *pgconn.PgConn, dstConn *pgx.Conn, table string) (int64, error) {
	cols, err := columnList(ctx, dstConn, table)
	if err != nil {
		return 0, err
	}
	ident := pgx.Identifier{table}.Sanitize()
	pr, pw := io.Pipe()
	errc := make(chan error, 1)
	go func() {
		_, err := src.CopyTo(ctx, pw, fmt.Sprintf("COPY %s (%s) TO STDOUT (FORMAT binary)", ident, cols))
		pw.CloseWithError(err)
		errc <- err
	}()
	tag, err := dst.CopyFrom(ctx, pr, fmt.Sprintf("COPY %s (%s) FROM STDIN (FORMAT binary)", ident, cols))
	// Unblock the reader side if CopyFrom stopped early, then wait for it.
	pr.CloseWithError(errors.New("replica: copy aborted"))
	srcErr := <-errc
	if srcErr != nil {
		return 0, fmt.Errorf("replica: seed: copy %s out of the primary: %w", table, srcErr)
	}
	if err != nil {
		return 0, fmt.Errorf("replica: seed: copy %s into the replica: %w", table, err)
	}
	return tag.RowsAffected(), nil
}

func columnList(ctx context.Context, c *pgx.Conn, table string) (string, error) {
	rows, err := c.Query(ctx, `
		SELECT a.attname
		FROM pg_attribute a
		WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY a.attnum`, pgx.Identifier{table}.Sanitize())
	if err != nil {
		return "", fmt.Errorf("replica: seed: columns of %s: %w", table, err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return "", fmt.Errorf("replica: seed: columns of %s: %w", table, err)
	}
	if len(names) == 0 {
		return "", fmt.Errorf("replica: seed: table %s has no columns in the replica", table)
	}
	return quoteList(names), nil
}

// largestFirst orders tables by their size on the primary, largest first, so
// the longest copy starts at once instead of last.
func largestFirst(ctx context.Context, q Querier, tables []string) ([]string, error) {
	rows, err := q.Query(ctx, `
		SELECT t FROM unnest($1::text[]) AS t
		ORDER BY pg_total_relation_size(to_regclass(quote_ident(t))) DESC NULLS LAST, t`, tables)
	if err != nil {
		return nil, fmt.Errorf("replica: seed: order tables by size: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("replica: seed: order tables by size: %w", err)
	}
	if len(out) != len(tables) {
		return nil, fmt.Errorf("replica: seed: ordered %d of %d tables", len(out), len(tables))
	}
	return out, nil
}

// rebuildIndexes recreates every saved secondary index, on up to workers
// connections, and forgets each definition once its index exists. It returns
// the number of indexes built.
func rebuildIndexes(ctx context.Context, pool *pgxpool.Pool, workers int, log *slog.Logger) (int, error) {
	rows, err := pool.Query(ctx, `SELECT index_name, definition FROM `+seedIndexTable+` ORDER BY table_name, index_name`)
	if err != nil {
		return 0, fmt.Errorf("replica: seed: read saved indexes: %w", err)
	}
	type idx struct{ name, def string }
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (idx, error) {
		var i idx
		err := r.Scan(&i.name, &i.def)
		return i, err
	})
	if err != nil {
		return 0, fmt.Errorf("replica: seed: read saved indexes: %w", err)
	}

	queue := make(chan idx, len(list))
	for _, i := range list {
		queue <- i
	}
	close(queue)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for range min(workers, max(len(list), 1)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range queue {
				mu.Lock()
				stop := firstErr != nil
				mu.Unlock()
				if stop {
					return
				}
				t0 := time.Now()
				// IF NOT EXISTS: an interrupted rebuild may have built this one
				// already and died before forgetting it.
				def := strings.Replace(i.def, "CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ", 1)
				def = strings.Replace(def, "CREATE UNIQUE INDEX ", "CREATE UNIQUE INDEX IF NOT EXISTS ", 1)
				_, err := pool.Exec(ctx, def+"; DELETE FROM "+seedIndexTable+" WHERE index_name = '"+
					strings.ReplaceAll(i.name, "'", "''")+"'")
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("replica: seed: rebuild index %s: %w", i.name, err)
					}
					mu.Unlock()
					return
				}
				log.Debug("replica: index rebuilt", "index", i.name, "took", time.Since(t0))
			}
		}()
	}
	wg.Wait()
	return len(list), firstErr
}

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = pgx.Identifier{n}.Sanitize()
	}
	return strings.Join(q, ", ")
}
