package ordering

import (
	"context"
	"errors"
	"fmt"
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

	// elementID is the submodel_element.id of the probe Property, which is also
	// the primary key of its property_element detail row. A value-only PATCH
	// writes that row and nothing else, so the id is the whole filter this
	// reader needs.
	elementID int64

	cancel context.CancelFunc
	done   chan struct{}

	// txCommitTime is the commit timestamp of the transaction currently being
	// decoded, carried from its BEGIN to the changes framed by it. Owned by the
	// stream goroutine alone — written and read only in handle — so it needs no
	// lock, unlike entries below.
	txCommitTime time.Time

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
}

// Defaults for the reader's own PostgreSQL objects. They are deliberately not
// the adapter's: see the type comment on why the publication must not be
// shared.
const (
	DefaultTruthSlotName    = "ordering_truth_slot"
	DefaultTruthPublication = "ordering_truth_pub"

	// truthTable is the only table this reader decodes. A Property $value PATCH
	// touches exactly this one — BaSyx Go issues
	// `UPDATE property_element SET value_text = …, … WHERE id = $1` and neither
	// writes submodel_element nor touches submodel at all.
	truthTable = "property_element"
)

// NewPostgresTruth resolves the probe element, prepares the publication and
// creates the replication slot. It does not start streaming — see Start.
func NewPostgresTruth(ctx context.Context, cfg PostgresTruthConfig) (*PostgresTruth, error) {
	if cfg.SlotName == "" {
		cfg.SlotName = DefaultTruthSlotName
	}
	if cfg.Publication == "" {
		cfg.Publication = DefaultTruthPublication
	}

	elementID, err := resolveProbeElementID(ctx, cfg)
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
		replConn:    replConn,
		queryURI:    cfg.QueryURI,
		slotName:    cfg.SlotName,
		publication: cfg.Publication,
		elementID:   elementID,
		done:        make(chan struct{}),
	}, nil
}

// resolveProbeElementID maps the submodel identifier and idShort path onto the
// surrogate key the WAL speaks in. The WAL carries no business identifiers on
// the detail table, so this translation has to happen once, up front, while the
// element is known to exist.
func resolveProbeElementID(ctx context.Context, cfg PostgresTruthConfig) (int64, error) {
	conn, err := pgx.Connect(ctx, cfg.QueryURI)
	if err != nil {
		return 0, fmt.Errorf("ordering: postgres query connect: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var id int64
	err = conn.QueryRow(ctx, `
		SELECT se.id
		FROM submodel_element se
		WHERE se.submodel_id = (SELECT id FROM submodel WHERE submodel_identifier = $1)
		  AND se.idshort_path = $2
	`, cfg.SubmodelID, cfg.ElementPath).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("ordering: probe element %s/%s not found in submodel_element",
			cfg.SubmodelID, cfg.ElementPath)
	}
	if err != nil {
		return 0, fmt.Errorf("ordering: resolve probe element: %w", err)
	}
	return id, nil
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
	stmt := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", cfg.Publication, truthTable)
	if exists {
		// Reconcile rather than assume: an older run may have pinned a
		// different table set, and a publication that does not include
		// property_element yields a reader that connects cleanly and sees
		// nothing.
		stmt = fmt.Sprintf("ALTER PUBLICATION %s SET TABLE %s", cfg.Publication, truthTable)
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

	case *pglogrepl.RelationMessage:
		relations[m.RelationID] = m.RelationName
		names := make([]string, 0, len(m.Columns))
		for _, c := range m.Columns {
			names = append(names, c.Name)
		}
		columns[m.RelationID] = names

	case *pglogrepl.UpdateMessage:
		if relations[m.RelationID] != truthTable || m.NewTuple == nil {
			return
		}
		row := tupleColumns(columns[m.RelationID], m.NewTuple)
		if row["id"] != strconv.FormatInt(t.elementID, 10) {
			return
		}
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
				t.entries = append(t.entries, TruthEntry{Value: v, At: at, DBTime: t.txCommitTime})
				t.mu.Unlock()
				return
			}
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
