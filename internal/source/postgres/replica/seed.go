package replica

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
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
	// SystemID is the primary cluster's system identifier.
	SystemID        string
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
	// Before the slot exists: from here until the state is written, a failed
	// seed leaves a slot with no replica position, which the next start may
	// only redo because of this marker.
	if _, err := cfg.Replica.Exec(ctx, `INSERT INTO `+seedPendTable+` (slot) VALUES ($1) ON CONFLICT DO NOTHING`,
		cfg.SlotName); err != nil {
		return res, fmt.Errorf("replica: seed: mark seed pending: %w", err)
	}

	replConn, err := pgconn.Connect(ctx, cfg.PrimaryReplURI)
	if err != nil {
		return res, fmt.Errorf("replica: seed: replication connect: %w", err)
	}
	defer replConn.Close(context.Background())

	sys, err := pglogrepl.IdentifySystem(ctx, replConn)
	if err != nil {
		return res, fmt.Errorf("replica: seed: identify primary: %w", err)
	}
	res.SystemID = sys.SystemID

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
	if err := reindexPrimaryKeys(ctx, cfg.Replica, cfg.Tables, workers, log); err != nil {
		return res, err
	}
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
	if err := writeSeedState(ctx, tx, res.ConsistentPoint, res.SystemID); err != nil {
		return res, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+seedPendTable); err != nil {
		return res, fmt.Errorf("replica: seed: clear seed marker: %w", err)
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

// readPathIndexes are the secondary indexes the replica keeps, by table and
// column list. Everything else BaSyx creates (trigram GIN indexes for
// searching, idShort and admin-timestamp indexes for listing and filtering) serves
// queries the replica never answers, and the largest of them alone is several
// gigabytes at 40k shells. The replica is read only by BaSyx Go's embedded read path and the
// identity lookups, which go by primary key, by parent, by root, by submodel
// and by identifier.
//
// Matching by columns rather than index name keeps the set stable across a
// BaSyx patch that renames an index. Foreign-key support indexes are not
// needed: the apply runs with cascades off and deletes by primary key.
var readPathIndexes = map[string][][]string{
	"aas":                          {{"aas_id"}},
	"submodel":                     {{"submodel_identifier"}},
	"submodel_element":             {{"parent_sme_id", "position"}, {"submodel_id", "parent_sme_id"}, {"submodel_id", "idshort_path"}, {"root_sme_id"}},
	"multilanguage_property_value": {{"submodel_element_id", "language"}},
	"submodel_element_qualifier":   {{"sme_id"}},
	"operation_variable":           {{"operation_id"}},
	"specific_asset_id":            {{"asset_information_id"}},
	"aas_submodel_reference":       {{"aas_id"}},
	"specific_asset_id_supplemental_semantic_id_reference": {{"specific_asset_id_id"}},
}

// keepIndex reports whether a btree index over cols on table is on the
// replica's read path. Every *_reference_key and *_reference_payload table
// keeps its reference_id index: reference keys and payloads are always read
// by their reference. Some tables have no such index, only a unique
// constraint that leads with reference_id (aas_submodel_reference_key:
// reference_id, position); the seed replaces it with a plain index
// (uniqueReplacements).
func keepIndex(table, method string, cols []string) bool {
	if method != "btree" || len(cols) == 0 {
		return false
	}
	if isReferenceDetail(table) && slices.Equal(cols, []string{"reference_id"}) {
		return true
	}
	for _, want := range readPathIndexes[table] {
		if slices.Equal(cols, want) {
			return true
		}
	}
	return false
}

// dropSecondaryIndexes drops every index on tables that does not back a
// constraint, and saves the definitions of those on the read path
// (keepIndex) for the rebuild after the copy. The others are gone for good.
// Primary keys stay; unique constraints other than the primary key are
// dropped (see dropUniqueConstraints below).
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

	// Unique constraints other than the primary key go first, for good. The
	// primary enforces them; the replica only mirrors rows the primary already
	// accepted, in the order it accepted them, so they can never reject a row
	// there. What they do cost is size: maintained row by row during the copy,
	// the two sibling constraints on submodel_element alone come to 2.2 GB at
	// 40k shells. Where such a constraint was the only index a read path
	// needs, a plain index on its columns takes its place (uniqueReplacements).
	dropped, err := dropUniqueConstraints(ctx, tx, tables)
	if err != nil {
		return err
	}

	// cols is NULL for an index with an expression column; such an index is
	// never on the read path.
	rows, err := tx.Query(ctx, `
		SELECT i.relname, t.relname, am.amname, pg_get_indexdef(i.oid),
		       (SELECT array_agg(a.attname::text ORDER BY k.ord)
		        FROM unnest(x.indkey) WITH ORDINALITY AS k(attnum, ord)
		        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum)
		FROM pg_index x
		JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		JOIN pg_am am ON am.oid = i.relam
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = 'public'
		  AND t.relname = ANY($1)
		  AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = x.indexrelid)`, tables)
	if err != nil {
		return fmt.Errorf("replica: seed: list secondary indexes: %w", err)
	}
	type idx struct {
		name, table, method, def string
		cols                     []string
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (idx, error) {
		var i idx
		err := r.Scan(&i.name, &i.table, &i.method, &i.def, &i.cols)
		return i, err
	})
	if err != nil {
		return fmt.Errorf("replica: seed: list secondary indexes: %w", err)
	}
	save := func(name, table, def string) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO `+seedIndexTable+` (index_name, table_name, definition) VALUES ($1, $2, $3)
			ON CONFLICT (index_name) DO NOTHING`, name, table, def); err != nil {
			return fmt.Errorf("replica: seed: save index %s: %w", name, err)
		}
		return nil
	}
	var kept []tableCols
	for _, i := range list {
		if keepIndex(i.table, i.method, i.cols) {
			if err := save(i.name, i.table, i.def); err != nil {
				return err
			}
			kept = append(kept, tableCols{table: i.table, cols: i.cols})
		}
		if _, err := tx.Exec(ctx, "DROP INDEX "+pgx.Identifier{i.name}.Sanitize()); err != nil {
			return fmt.Errorf("replica: seed: drop index %s: %w", i.name, err)
		}
	}
	for _, r := range uniqueReplacements(dropped, kept) {
		if err := save(r.name, r.table, r.definition()); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("replica: seed: commit index drop: %w", err)
	}
	return nil
}

// tableCols is an index's or a constraint's table and column list.
type tableCols struct {
	table string
	cols  []string
}

// uniqueCon is a unique constraint the seed dropped, with its columns in
// constraint order.
type uniqueCon struct {
	name string
	tableCols
}

// definition is a plain btree index over the constraint's columns, named
// like the constraint (whose own index went with it).
func (c uniqueCon) definition() string {
	return "CREATE INDEX " + pgx.Identifier{c.name}.Sanitize() + " ON public." +
		pgx.Identifier{c.table}.Sanitize() + " USING btree (" + quoteList(c.cols) + ")"
}

// isReferenceDetail reports whether table holds the keys or the payload of
// references, which are always read by reference_id.
func isReferenceDetail(table string) bool {
	return strings.HasSuffix(table, "_reference_key") || strings.HasSuffix(table, "_reference_payload")
}

// uniqueReplacements are the dropped unique constraints that were the read
// path's index and that no kept secondary index already serves:
//   - on a reference key or payload table, one that leads with reference_id,
//     unless a kept index there leads with it too
//   - elsewhere, one whose columns keepIndex names, unless a kept index has
//     the same columns
func uniqueReplacements(dropped []uniqueCon, kept []tableCols) []uniqueCon {
	var out []uniqueCon
	for _, c := range dropped {
		if len(c.cols) == 0 {
			continue
		}
		byReference := isReferenceDetail(c.table) && c.cols[0] == "reference_id"
		if !byReference && !keepIndex(c.table, "btree", c.cols) {
			continue
		}
		if slices.ContainsFunc(kept, func(k tableCols) bool {
			if k.table != c.table {
				return false
			}
			if byReference {
				return len(k.cols) > 0 && k.cols[0] == "reference_id"
			}
			return slices.Equal(k.cols, c.cols)
		}) {
			continue
		}
		out = append(out, c)
	}
	return out
}

// dropUniqueConstraints drops every unique constraint on tables and returns
// them with their columns.
func dropUniqueConstraints(ctx context.Context, tx pgx.Tx, tables []string) ([]uniqueCon, error) {
	rows, err := tx.Query(ctx, `
		SELECT t.relname, c.conname,
		       (SELECT array_agg(a.attname::text ORDER BY k.ord)
		        FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
		        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum)
		FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = 'public' AND c.contype = 'u' AND t.relname = ANY($1)`, tables)
	if err != nil {
		return nil, fmt.Errorf("replica: seed: list unique constraints: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (uniqueCon, error) {
		var c uniqueCon
		err := r.Scan(&c.table, &c.name, &c.cols)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("replica: seed: list unique constraints: %w", err)
	}
	for _, c := range list {
		if _, err := tx.Exec(ctx, "ALTER TABLE "+pgx.Identifier{c.table}.Sanitize()+
			" DROP CONSTRAINT "+pgx.Identifier{c.name}.Sanitize()); err != nil {
			return nil, fmt.Errorf("replica: seed: drop unique constraint %s on %s: %w", c.name, c.table, err)
		}
	}
	return list, nil
}

// reindexPrimaryKeys rebuilds the primary-key index of every non-empty table
// after the copy. COPY has to maintain it row by row (the apply finds rows
// by it, so it cannot be dropped), which leaves it about 75 % larger than a
// sorted build; REINDEX replaces it with the compact one.
func reindexPrimaryKeys(ctx context.Context, pool *pgxpool.Pool, tables []string, workers int, log *slog.Logger) error {
	rows, err := pool.Query(ctx, `
		SELECT i.relname
		FROM pg_index x
		JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_class t ON t.oid = x.indrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = 'public' AND x.indisprimary AND t.relname = ANY($1)
		  AND t.relpages > 0
		ORDER BY pg_relation_size(i.oid) DESC`, tables)
	if err != nil {
		return fmt.Errorf("replica: seed: list primary keys: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("replica: seed: list primary keys: %w", err)
	}
	return parallel(ctx, names, workers, func(name string) error {
		t0 := time.Now()
		if _, err := pool.Exec(ctx, "REINDEX INDEX "+pgx.Identifier{name}.Sanitize()); err != nil {
			return fmt.Errorf("replica: seed: reindex %s: %w", name, err)
		}
		log.Debug("replica: primary key reindexed", "index", name, "took", time.Since(t0))
		return nil
	})
}

// parallel runs fn over items on up to workers goroutines and returns the
// first error; once one fails, the remaining items are skipped.
func parallel[T any](ctx context.Context, items []T, workers int, fn func(T) error) error {
	queue := make(chan T, len(items))
	for _, it := range items {
		queue <- it
	}
	close(queue)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for range min(max(workers, 1), max(len(items), 1)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for it := range queue {
				mu.Lock()
				stop := firstErr != nil
				mu.Unlock()
				if stop || ctx.Err() != nil {
					return
				}
				if err := fn(it); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr == nil {
		firstErr = ctx.Err()
	}
	return firstErr
}

// truncateAll empties every copied table and forgets the replica's position
// in one statement. Truncating them together is what lets the foreign keys
// between them stand without CASCADE.
func truncateAll(ctx context.Context, pool *pgxpool.Pool, tables []string) error {
	// The outbox goes too: rows of the previous replica would interleave with
	// the new ones, and their positions may not even be of this cluster.
	all := append(slices.Clone(tables), outboxTable)
	if _, err := pool.Exec(ctx, "TRUNCATE "+quoteList(all)+"; DELETE FROM "+stateTable); err != nil {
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

	err = parallel(ctx, list, workers, func(i idx) error {
		t0 := time.Now()
		// IF NOT EXISTS: an interrupted rebuild may have built this one
		// already and died before forgetting it.
		def := strings.Replace(i.def, "CREATE INDEX ", "CREATE INDEX IF NOT EXISTS ", 1)
		def = strings.Replace(def, "CREATE UNIQUE INDEX ", "CREATE UNIQUE INDEX IF NOT EXISTS ", 1)
		if _, err := pool.Exec(ctx, def+"; DELETE FROM "+seedIndexTable+" WHERE index_name = '"+
			strings.ReplaceAll(i.name, "'", "''")+"'"); err != nil {
			return fmt.Errorf("replica: seed: rebuild index %s: %w", i.name, err)
		}
		log.Debug("replica: index rebuilt", "index", i.name, "took", time.Since(t0))
		return nil
	})
	return len(list), err
}

func quoteList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = pgx.Identifier{n}.Sanitize()
	}
	return strings.Join(q, ", ")
}
