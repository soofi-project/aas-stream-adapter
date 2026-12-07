package ordering

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// PostgresTruth records the database's commit sequence on PostgreSQL: the value
// the probe element held after each commit, in write-ahead-log order.
//
// It is the counterpart of Truth (MongoDB) and holds the same property for the
// same reason. Mongo's reader asks for the *recorded* post-image
// (options.Required) rather than UpdateLookup, because a re-read after the fact
// can return a later write's value for an earlier commit — the very defect the
// measurement is looking for in the arms. On PostgreSQL the equivalent is the
// WAL itself: logical decoding delivers an UPDATE record carrying the new tuple
// of exactly the transaction that produced it, and delivers records in commit
// (LSN) order. Nothing is read back, so nothing can be overwritten in flight.
//
// Two deliberate choices about independence:
//
//   - This is not a tap on the adapter. The adapter ships a full WAL streamer
//     (internal/source/postgres/cdc), and reusing it would make the yardstick
//     share every bug with the arm it measures. The evaluation module does not
//     depend on the adapter module, and this reader keeps it that way: it
//     decodes pgoutput directly and understands exactly one table.
//   - It creates its own publication rather than joining the adapter's. The
//     adapter reconciles its publication's table set on startup
//     (ALTER PUBLICATION … SET TABLE); sharing one would have the two fight
//     over it, and a lost round would silently stop the yardstick.
//
// The slot is temporary: if a run dies, PostgreSQL drops it on disconnect
// instead of retaining WAL forever for a reader that never comes back.
type PostgresTruth struct {
	replConn *pgconn.PgConn
	queryURI string

	slotName    string
	publication string

	// submodelSurrogates holds the probe submodels' `submodel.id`, formatted as
	// the WAL renders them. The WAL speaks in surrogate keys, so an element row
	// can only be attributed to a probe submodel by this number. One member
	// unless RecordInserts is on, which spreads the load over several.
	submodelSurrogates map[string]bool

	// probeLeaf is the trailing idShort of the configured element path. It, not
	// the whole path, is what identifies the probe across the run: renaming the
	// containing collection moves the path without the element ceasing to be
	// the probe.
	probeLeaf string

	// recordInserts, containerPath and recordLeaf configure the opt-in INSERT
	// capture (see PostgresTruthConfig.RecordInserts). With recordInserts off
	// the other two are unused.
	recordInserts bool
	containerPath string
	recordLeaf    string

	cancel context.CancelFunc
	done   chan struct{}

	// txCommitTime is the commit timestamp of the transaction currently being
	// decoded, carried from its BEGIN to the changes framed by it. Owned by the
	// stream goroutine alone — written and read only in handle — so it needs no
	// lock, unlike entries below.
	txCommitTime time.Time

	// txCommitLSN is the commit LSN of the transaction currently being decoded,
	// taken from the BEGIN message's final LSN. It becomes each entry's
	// CommitID, the same identifier the adapter derives for its spans and the
	// wire payload, so the two sides of the harness join on it. Owned by the
	// stream goroutine alone, like txCommitTime.
	txCommitLSN pglogrepl.LSN

	// paths maps submodel_element.id onto the idshort_path that element carries
	// *at the point in the log currently being decoded*. Seeded from a scan
	// before streaming starts and advanced by the submodel_element records as
	// they arrive, so a property_element update is dated by the paths that were
	// in force when it committed and not by the ones a later rename installed.
	//
	// This is the same invariant the adapter's replica maintains, and it
	// is rebuilt here rather than imported on purpose: a yardstick that borrows
	// the mechanism under test cannot detect that mechanism failing. The two
	// implementations agreeing is the measurement; the two implementations
	// being one is a tautology.
	//
	// Owned by the stream goroutine alone, like txCommitTime.
	paths map[int64]string

	// lastValues holds each probe element's value as of the point in the log
	// currently being decoded, so a transaction that moves the probe without
	// writing its value can still be recorded with the value it carried.
	// Owned by the stream goroutine alone, like paths.
	lastValues map[int64]int64

	// txMoved and txWritten track, for the transaction currently being
	// decoded, which probe elements changed path and which had their value
	// recorded. At its COMMIT a moved probe whose value the transaction did not
	// write becomes one entry (see recordMoves). Owned by the stream goroutine
	// alone, reset at every BEGIN.
	txMoved   map[int64]time.Time
	txWritten map[int64]bool

	mu      sync.Mutex
	entries []TruthEntry
	err     error
}

// PostgresTruthConfig names what the reader needs to attach itself.
//
// ReplURI must carry replication=database; QueryURI is an ordinary connection,
// used once to resolve the probe element and to create the publication.
type PostgresTruthConfig struct {
	ReplURI     string
	QueryURI    string
	SubmodelID  string
	ElementPath string
	SlotName    string
	Publication string

	// RecordInserts opts into capturing values that arrive as INSERTs: a new
	// record POSTed into a collection (the PCN workload) never produces an
	// UPDATE, so without this the yardstick would be empty. Off by default
	// because a PUT replace re-inserts rows carrying old values (see handle);
	// the PCN workload issues no PUT, so its INSERTs are all new values.
	RecordInserts bool
	// SubmodelIDs replaces SubmodelID when RecordInserts is on: the PCN
	// workload writes to many submodels, so that no two sessions ever share
	// one. Empty means SubmodelID alone.
	SubmodelIDs []string
	// ContainerPath is the collection the records are POSTed into, and
	// ProbeLeaf the idShort of the value-bearing Property inside each record.
	// A captured INSERT's element path must be ContainerPath.<record>.ProbeLeaf.
	// Defaults: PCNRecordsIDShort and PCNProbeIDShort.
	ContainerPath string
	ProbeLeaf     string
}

// Defaults for the reader's own PostgreSQL objects. They are deliberately not
// the adapter's: see the type comment on why the publication must not be
// shared.
const (
	DefaultTruthSlotName    = "ordering_truth_slot"
	DefaultTruthPublication = "ordering_truth_pub"

	// truthValueTable carries the probe's value. A Property $value PATCH touches
	// exactly this one — BaSyx Go issues
	// `UPDATE property_element SET value_text = …, … WHERE id = $1` and neither
	// writes submodel_element nor touches submodel at all.
	truthValueTable = "property_element"

	// truthIdentityTable carries the probe's address. It is decoded for the
	// same reason the value table is: the path an element had at a commit is
	// only knowable from the log, because by the time a run is scored the
	// database holds whatever the last rename left. A reader that queried it
	// back would answer every commit with the final path and could never
	// report a misaddressing.
	truthIdentityTable = "submodel_element"
)

// truthTables is the reader's publication set.
var truthTables = []string{truthValueTable, truthIdentityTable}

// NewPostgresTruth resolves the probe element, prepares the publication and
// creates the replication slot. It does not start streaming — see Start.
func NewPostgresTruth(ctx context.Context, cfg PostgresTruthConfig) (*PostgresTruth, error) {
	if cfg.SlotName == "" {
		cfg.SlotName = DefaultTruthSlotName
	}
	if cfg.Publication == "" {
		cfg.Publication = DefaultTruthPublication
	}

	probeLeaf := lastPathSegment(cfg.ElementPath)
	var (
		surrogates []int64
		paths      map[int64]string
		err        error
	)
	if cfg.RecordInserts {
		if cfg.ContainerPath == "" {
			cfg.ContainerPath = PCNRecordsIDShort
		}
		if cfg.ProbeLeaf == "" {
			cfg.ProbeLeaf = PCNProbeIDShort
		}
		if len(cfg.SubmodelIDs) == 0 {
			cfg.SubmodelIDs = []string{cfg.SubmodelID}
		}
		surrogates, paths, err = resolveRecordContainers(ctx, cfg)
	} else {
		var surrogate int64
		surrogate, paths, err = resolveProbeElements(ctx, cfg)
		surrogates = []int64{surrogate}
	}
	if err != nil {
		return nil, err
	}
	if err := ensureTruthPublication(ctx, cfg); err != nil {
		return nil, err
	}

	replConn, err := pgconn.Connect(ctx, cfg.ReplURI)
	if err != nil {
		return nil, fmt.Errorf("ordering: postgres replication connect: %w", err)
	}
	// A leftover slot from a killed run would resume at that run's position and
	// replay its commits into this run's yardstick, so drop before creating.
	// A temporary slot normally disappears with its connection; this covers the
	// case where it did not.
	_ = pglogrepl.DropReplicationSlot(ctx, replConn, cfg.SlotName,
		pglogrepl.DropReplicationSlotOptions{Wait: true})
	if _, err := pglogrepl.CreateReplicationSlot(ctx, replConn, cfg.SlotName, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{
			Temporary: true,
			Mode:      pglogrepl.LogicalReplication,
		}); err != nil {
		_ = replConn.Close(ctx)
		return nil, fmt.Errorf("ordering: create truth slot %q: %w", cfg.SlotName, err)
	}

	return &PostgresTruth{
		replConn:           replConn,
		queryURI:           cfg.QueryURI,
		slotName:           cfg.SlotName,
		publication:        cfg.Publication,
		submodelSurrogates: surrogateSet(surrogates),
		probeLeaf:          probeLeaf,
		recordInserts:      cfg.RecordInserts,
		containerPath:      cfg.ContainerPath,
		recordLeaf:         cfg.ProbeLeaf,
		paths:              paths,
		done:               make(chan struct{}),
	}, nil
}

// surrogateSet keys submodel surrogates the way the WAL renders them, so
// noteElementPath compares exactly the string it always compared.
func surrogateSet(ids []int64) map[string]bool {
	set := make(map[string]bool, len(ids))
	for _, id := range ids {
		set[strconv.FormatInt(id, 10)] = true
	}
	return set
}

// resolveProbeElements seeds the identity map: the probe submodel's surrogate
// key, and every one of its elements' current idShort path. The WAL carries no
// business identifiers on the detail tables, so this translation has to happen
// once, up front, while the elements are known to exist.
//
// Every element of the submodel, not only the probe: BaSyx Go implements a PUT
// replace as DELETE + INSERT inside one transaction, so the rename workload
// destroys the probe's row and creates a new one under a new surrogate key. A
// reader pinned to the id it resolved here would go blind at the first rename
// and report an empty tail instead of the paths it was built to check. The map
// is therefore keyed by whatever the log says exists, and the probe is
// recognised by its trailing idShort.
//
// The configured path is still required to resolve: a run pointed at an element
// that is not there must fail at startup rather than produce an empty yardstick
// that looks like a broker delivering nothing.
func resolveProbeElements(ctx context.Context, cfg PostgresTruthConfig) (int64, map[int64]string, error) {
	conn, err := pgx.Connect(ctx, cfg.QueryURI)
	if err != nil {
		return 0, nil, fmt.Errorf("ordering: postgres query connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var submodelSurrogate int64
	err = conn.QueryRow(ctx,
		`SELECT id FROM submodel WHERE submodel_identifier = $1`, cfg.SubmodelID).Scan(&submodelSurrogate)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, fmt.Errorf("ordering: probe submodel %s not found", cfg.SubmodelID)
	}
	if err != nil {
		return 0, nil, fmt.Errorf("ordering: resolve probe submodel: %w", err)
	}

	rows, err := conn.Query(ctx,
		`SELECT id, idshort_path FROM submodel_element WHERE submodel_id = $1`, submodelSurrogate)
	if err != nil {
		return 0, nil, fmt.Errorf("ordering: resolve probe elements: %w", err)
	}
	defer rows.Close()

	paths := make(map[int64]string)
	found := false
	for rows.Next() {
		var id int64
		var path string
		if err := rows.Scan(&id, &path); err != nil {
			return 0, nil, fmt.Errorf("ordering: resolve probe elements: %w", err)
		}
		paths[id] = path
		if path == cfg.ElementPath {
			found = true
		}
	}
	if err := rows.Err(); err != nil {
		return 0, nil, fmt.Errorf("ordering: resolve probe elements: %w", err)
	}
	if !found {
		return 0, nil, fmt.Errorf("ordering: probe element %s/%s not found in submodel_element",
			cfg.SubmodelID, cfg.ElementPath)
	}
	return submodelSurrogate, paths, nil
}

// resolveRecordContainers is resolveProbeElements for the INSERT capture: it
// seeds the identity map over every configured submodel. The probe element
// cannot be required to exist here — the records it will live in are POSTed
// only once the load runs — so the record container is required instead, in
// every submodel. A missing submodel or container must fail at startup for the
// same reason a missing probe does: otherwise the run would produce an empty
// yardstick that looks like a broker delivering nothing.
func resolveRecordContainers(ctx context.Context, cfg PostgresTruthConfig) ([]int64, map[int64]string, error) {
	conn, err := pgx.Connect(ctx, cfg.QueryURI)
	if err != nil {
		return nil, nil, fmt.Errorf("ordering: postgres query connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	rows, err := conn.Query(ctx,
		`SELECT id, submodel_identifier FROM submodel WHERE submodel_identifier = ANY($1)`, cfg.SubmodelIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("ordering: resolve record submodels: %w", err)
	}
	byIdentifier := make(map[string]int64, len(cfg.SubmodelIDs))
	for rows.Next() {
		var id int64
		var identifier string
		if err := rows.Scan(&id, &identifier); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("ordering: resolve record submodels: %w", err)
		}
		byIdentifier[identifier] = id
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("ordering: resolve record submodels: %w", err)
	}
	surrogates := make([]int64, 0, len(cfg.SubmodelIDs))
	for _, identifier := range cfg.SubmodelIDs {
		id, ok := byIdentifier[identifier]
		if !ok {
			return nil, nil, fmt.Errorf("ordering: record submodel %s not found", identifier)
		}
		surrogates = append(surrogates, id)
	}

	rows, err = conn.Query(ctx,
		`SELECT id, submodel_id, idshort_path FROM submodel_element WHERE submodel_id = ANY($1)`, surrogates)
	if err != nil {
		return nil, nil, fmt.Errorf("ordering: resolve record elements: %w", err)
	}
	defer rows.Close()
	paths := make(map[int64]string)
	withContainer := make(map[int64]bool, len(surrogates))
	for rows.Next() {
		var id, submodel int64
		var path string
		if err := rows.Scan(&id, &submodel, &path); err != nil {
			return nil, nil, fmt.Errorf("ordering: resolve record elements: %w", err)
		}
		paths[id] = path
		if path == cfg.ContainerPath {
			withContainer[submodel] = true
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("ordering: resolve record elements: %w", err)
	}
	for i, id := range surrogates {
		if !withContainer[id] {
			return nil, nil, fmt.Errorf("ordering: record container %s/%s not found in submodel_element",
				cfg.SubmodelIDs[i], cfg.ContainerPath)
		}
	}
	return surrogates, paths, nil
}

// ensureTruthPublication creates the reader's publication if it is absent and
// pins it to the one table this reader decodes.
func ensureTruthPublication(ctx context.Context, cfg PostgresTruthConfig) error {
	conn, err := pgx.Connect(ctx, cfg.QueryURI)
	if err != nil {
		return fmt.Errorf("ordering: postgres query connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var exists bool
	if err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`,
		cfg.Publication).Scan(&exists); err != nil {
		return fmt.Errorf("ordering: check publication: %w", err)
	}
	tables := strings.Join(truthTables, ", ")
	stmt := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", cfg.Publication, tables)
	if exists {
		// Reconcile rather than assume: an older run may have pinned a
		// different table set, and a publication that does not include
		// property_element yields a reader that connects cleanly and sees
		// nothing. Since the identity table was added, an unreconciled
		// publication left by an older build would be worse than that — it
		// would deliver values with no renames to date them by, so every
		// post-rename commit would be attributed to the pre-rename path and the
		// yardstick itself would report the defect it exists to detect.
		stmt = fmt.Sprintf("ALTER PUBLICATION %s SET TABLE %s", cfg.Publication, tables)
	}
	if _, err := conn.Exec(ctx, stmt); err != nil {
		return fmt.Errorf("ordering: prepare publication %q: %w", cfg.Publication, err)
	}
	return nil
}

// Start opens the replication stream and collects committed probe values until
// Close. It returns once streaming is under way.
func (t *PostgresTruth) Start(ctx context.Context) error {
	streamCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	t.cancel = cancel

	sysID, err := pglogrepl.IdentifySystem(ctx, t.replConn)
	if err != nil {
		cancel()
		return fmt.Errorf("ordering: identify system: %w", err)
	}
	opts := pglogrepl.StartReplicationOptions{
		PluginArgs: []string{
			"proto_version '1'",
			fmt.Sprintf("publication_names '%s'", t.publication),
		},
	}
	if err := pglogrepl.StartReplication(ctx, t.replConn, t.slotName, sysID.XLogPos, opts); err != nil {
		cancel()
		return fmt.Errorf("ordering: start replication: %w", err)
	}

	go t.stream(streamCtx, sysID.XLogPos)
	return nil
}

// stream is the receive loop. Its only job is to append the probe's committed
// values in the order the WAL delivers them.
func (t *PostgresTruth) stream(ctx context.Context, startLSN pglogrepl.LSN) {
	defer close(t.done)

	// relations maps a pgoutput relation id onto its table name. pgoutput sends
	// the mapping once per relation and refers to it by id afterwards, so a
	// reader that ignores RelationMessage cannot tell which table an UPDATE
	// belongs to.
	relations := make(map[uint32]string)
	// valueColumn is filled from the same RelationMessage: column order is the
	// relation's, not one this reader may assume.
	columns := make(map[uint32][]string)

	nextStandby := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		msg, err := t.replConn.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			t.fail(fmt.Errorf("ordering: receive: %w", err))
			return
		}

		// Stamped on receipt, before parsing: parsing is this reader's own work
		// and belongs to the reader's delay, not to the interval being
		// measured. See TruthEntry on why this clock and not the database's.
		at := time.Now()

		if cd, ok := msg.(*pgproto3.CopyData); ok && len(cd.Data) > 0 {
			switch cd.Data[0] {
			case pglogrepl.XLogDataByteID:
				walData := cd.Data[1:]
				if len(walData) < 24 {
					continue
				}
				parsed, perr := pglogrepl.Parse(walData[24:])
				if perr != nil {
					// A message this reader cannot parse is not a defect of the
					// arms; skipping it silently, however, would understate the
					// yardstick, so it fails the run instead.
					t.fail(fmt.Errorf("ordering: parse pgoutput: %w", perr))
					return
				}
				t.handle(parsed, at, relations, columns)

			case pglogrepl.PrimaryKeepaliveMessageByteID:
				pkm, kerr := pglogrepl.ParsePrimaryKeepaliveMessage(cd.Data[1:])
				if kerr == nil && pkm.ReplyRequested {
					_ = pglogrepl.SendStandbyStatusUpdate(ctx, t.replConn,
						pglogrepl.StandbyStatusUpdate{WALWritePosition: startLSN})
				}
			}
		}

		if time.Since(nextStandby) > 10*time.Second {
			_ = pglogrepl.SendStandbyStatusUpdate(ctx, t.replConn,
				pglogrepl.StandbyStatusUpdate{WALWritePosition: startLSN})
			nextStandby = time.Now()
		}
	}
}

// handle turns one decoded pgoutput message into at most one recorded value.
//
// at is when this process received the WAL record carrying msg. txCommitTime is
// the database's own commit instant for the transaction currently being
// decoded, taken from its BEGIN — pgoutput frames every change between a BEGIN
// and a COMMIT, and both carry the same transaction commit timestamp, but only
// BEGIN arrives before the change it belongs to. Reading it off COMMIT instead
// would mean holding every value back until the transaction closed, for a
// timestamp that is identical.
func (t *PostgresTruth) handle(msg pglogrepl.Message, at time.Time, relations map[uint32]string, columns map[uint32][]string) {
	switch m := msg.(type) {
	case *pglogrepl.BeginMessage:
		t.txCommitTime = m.CommitTime
		t.txCommitLSN = m.FinalLSN
		t.txMoved = nil
		t.txWritten = nil

	case *pglogrepl.CommitMessage:
		t.recordMoves()

	case *pglogrepl.RelationMessage:
		relations[m.RelationID] = m.RelationName
		names := make([]string, 0, len(m.Columns))
		for _, c := range m.Columns {
			names = append(names, c.Name)
		}
		columns[m.RelationID] = names

	case *pglogrepl.InsertMessage:
		// By default only the identity table. A property_element INSERT is
		// ignored: the probe exists before the run starts, so its values enter
		// this sequence through the UPDATE the writer's PATCH produces, and a
		// commit that only moves the probe is recorded at its COMMIT (see
		// recordMoves).
		//
		// The opt-in exception is a record POSTed into the record container:
		// its value exists only as an INSERT. The element's base row precedes
		// its property_element row in the same transaction (BaSyx Go inserts
		// base nodes before type rows, and the foreign key between them is not
		// deferred), so its path is already in the map when the value arrives.
		if m.Tuple == nil {
			return
		}
		switch relations[m.RelationID] {
		case truthIdentityTable:
			t.noteElementPath(tupleColumns(columns[m.RelationID], m.Tuple))
		case truthValueTable:
			if t.recordInserts {
				t.noteRecordValue(tupleColumns(columns[m.RelationID], m.Tuple), at)
			}
		}

	case *pglogrepl.DeleteMessage:
		if relations[m.RelationID] != truthIdentityTable || m.OldTuple == nil {
			return
		}
		// The old tuple carries the primary key under every replica identity
		// worth having, and the key is all a removal needs. Elements leave the
		// map both through a rename's DELETE half and through the cascade of a
		// submodel delete.
		row := tupleColumns(columns[m.RelationID], m.OldTuple)
		if id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64); err == nil {
			delete(t.paths, id)
		}

	case *pglogrepl.UpdateMessage:
		if m.NewTuple == nil {
			return
		}
		row := tupleColumns(columns[m.RelationID], m.NewTuple)
		switch relations[m.RelationID] {
		case truthIdentityTable:
			// A rename. Applied here, in log order, so a value update decoded
			// after it is dated by the new path and one decoded before it by the
			// old — which is the whole point of maintaining this from the log
			// rather than querying it.
			before := t.pathOf(row)
			t.noteElementPath(row)
			t.noteMove(row, before, at)
		case truthValueTable:
			t.noteProbeValue(row, at)
		}
	}
}

// noteElementPath records an element's idShort path as of the record being
// decoded. Rows of other submodels are ignored; at evaluation scale the
// repository holds a great many of them.
func (t *PostgresTruth) noteElementPath(row map[string]string) {
	id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64)
	if err != nil {
		return
	}
	if !t.submodelSurrogates[strings.TrimSpace(row["submodel_id"])] {
		return
	}
	path := strings.TrimSpace(row["idshort_path"])
	if path == "" {
		// Unchanged-TOAST or null: the record says nothing about the path, so
		// the previous answer stands. Overwriting it with the empty string
		// would blank an address that never changed and read as a defect.
		return
	}
	t.paths[id] = path
}

// noteProbeValue records one committed probe value together with the path its
// element held at that commit.
func (t *PostgresTruth) noteProbeValue(row map[string]string, at time.Time) {
	id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64)
	if err != nil {
		return
	}
	path, known := t.paths[id]
	if !known || lastPathSegment(path) != t.probeLeaf {
		return
	}
	t.appendValue(row, path, at)
}

// noteRecordValue records the value of a newly inserted record's probe
// Property. Only a direct child of a direct child of the container counts —
// ContainerPath.<record>.ProbeLeaf — so a property of the same name elsewhere
// in the submodel, or nested deeper inside a record, is not mistaken for a
// record's identity. Elements of other submodels never reach the path map.
func (t *PostgresTruth) noteRecordValue(row map[string]string, at time.Time) {
	id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64)
	if err != nil {
		return
	}
	path, known := t.paths[id]
	if !known || !isRecordProbePath(path, t.containerPath, t.recordLeaf) {
		return
	}
	t.appendValue(row, path, at)
}

// isRecordProbePath reports whether path is container.<record>.leaf with a
// single, non-empty record segment.
func isRecordProbePath(path, container, leaf string) bool {
	rest, ok := strings.CutPrefix(path, container+".")
	if !ok {
		return false
	}
	record, ok := strings.CutSuffix(rest, "."+leaf)
	return ok && record != "" && !strings.Contains(record, ".")
}

// noteMove marks the probe as moved by the transaction being decoded when an
// identity-table UPDATE gives it a path. On BaSyx Go 1.1.5 and later a rename
// through the element endpoint keeps the row ids and rewrites idshort_path of
// the element and every descendant, so the probe's own row arrives here
// without its value being written.
func (t *PostgresTruth) noteMove(row map[string]string, before string, at time.Time) {
	id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64)
	if err != nil {
		return
	}
	path, known := t.paths[id]
	if !known || path == before || lastPathSegment(path) != t.probeLeaf {
		return
	}
	if t.txMoved == nil {
		t.txMoved = map[int64]time.Time{}
	}
	if _, seen := t.txMoved[id]; !seen {
		t.txMoved[id] = at
	}
}

// pathOf returns the path the element of row holds before row is applied, or
// "" if the reader does not know the element.
func (t *PostgresTruth) pathOf(row map[string]string) string {
	id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64)
	if err != nil {
		return ""
	}
	return t.paths[id]
}

// noteWritten remembers the value just recorded for an element, both as its
// last known value and as written by the transaction being decoded.
func (t *PostgresTruth) noteWritten(row map[string]string, v int64) {
	id, err := strconv.ParseInt(strings.TrimSpace(row["id"]), 10, 64)
	if err != nil {
		return
	}
	if t.lastValues == nil {
		t.lastValues = map[int64]int64{}
	}
	t.lastValues[id] = v
	if t.txWritten == nil {
		t.txWritten = map[int64]bool{}
	}
	t.txWritten[id] = true
}

// recordMoves runs at a transaction's COMMIT. A probe the transaction moved
// without writing its value is recorded once, with the value it already held
// and the path the transaction gave it. That is what the MongoDB reader
// records for the same commit, since every commit on the submodel document
// carries the probe in its post-image, and it is what a log-driven publisher
// delivers for that commit. Without it the rename's event would score as
// stale on PostgreSQL alone. A probe whose value is not yet known (moved
// before any recorded write) is skipped: nothing in the log says what it held.
func (t *PostgresTruth) recordMoves() {
	ids := make([]int64, 0, len(t.txMoved))
	for id := range t.txMoved {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		at := t.txMoved[id]
		if t.txWritten[id] {
			continue
		}
		v, known := t.lastValues[id]
		if !known {
			continue
		}
		t.mu.Lock()
		t.entries = append(t.entries, TruthEntry{Value: v, At: at, DBTime: t.txCommitTime, CommitID: commitIDFromLSN(t.txCommitLSN), Path: t.paths[id]})
		t.mu.Unlock()
	}
	t.txMoved = nil
	t.txWritten = nil
}

// appendValue parses the committed value off a property_element row and
// appends it, dated by the transaction currently being decoded.
func (t *PostgresTruth) appendValue(row map[string]string, path string, at time.Time) {
	// The probe writes an integer; whether BaSyx Go lands it in value_text
	// or value_num depends on the declared valueType, so accept either
	// rather than assume one.
	for _, col := range []string{"value_num", "value_text"} {
		raw := strings.TrimSpace(row[col])
		if raw == "" {
			continue
		}
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
			t.mu.Lock()
			t.entries = append(t.entries, TruthEntry{Value: v, At: at, DBTime: t.txCommitTime, CommitID: commitIDFromLSN(t.txCommitLSN), Path: path})
			t.mu.Unlock()
			t.noteWritten(row, v)
			return
		}
	}
}

// tupleColumns pairs a tuple's values with the relation's column names. Null
// and unchanged-toast columns come back as the empty string: neither can carry
// a probe value, and the caller only ever looks for one.
func tupleColumns(names []string, tuple *pglogrepl.TupleData) map[string]string {
	row := make(map[string]string, len(names))
	for i, col := range tuple.Columns {
		if i >= len(names) {
			break
		}
		if col.DataType == pglogrepl.TupleDataTypeNull || col.DataType == pglogrepl.TupleDataTypeToast {
			continue
		}
		row[names[i]] = string(col.Data)
	}
	return row
}

// Entries returns the timestamped commit sequence recorded so far, in WAL
// order.
func (t *PostgresTruth) Entries() []TruthEntry {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]TruthEntry, len(t.entries))
	copy(out, t.entries)
	return out
}

// Values returns the commit sequence recorded so far. It is the projection the
// ordering analysis works in; the latency join needs Entries.
func (t *PostgresTruth) Values() []int64 {
	return truthValues(t.Entries())
}

// Err reports a reader failure. A run whose yardstick failed has no yardstick,
// so the caller must abort rather than score the arms against a short sequence.
func (t *PostgresTruth) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// commitIDFromLSN formats a commit LSN exactly as the adapter does, so the
// truth's entries carry the same identifier that names the adapter's spans and
// the wire payload. The format is deliberately independent of the adapter's
// package: the yardstick must not import the mechanism under test, and the
// format is two lines — a divergence here is what a failing join is for.
func commitIDFromLSN(lsn pglogrepl.LSN) string {
	return fmt.Sprintf("%X", uint64(lsn))
}

func (t *PostgresTruth) fail(err error) {
	t.mu.Lock()
	if t.err == nil {
		t.err = err
	}
	t.mu.Unlock()
}

// Close stops the stream and releases the replication connection. The slot is
// temporary and goes with it.
func (t *PostgresTruth) Close(ctx context.Context) error {
	if t.cancel != nil {
		t.cancel()
		<-t.done
	}
	if t.replConn != nil {
		return t.replConn.Close(ctx)
	}
	return nil
}
