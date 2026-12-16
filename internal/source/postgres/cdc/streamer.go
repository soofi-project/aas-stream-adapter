package cdc

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type WalStreamer struct {
	replConn    *pgconn.PgConn
	queryPool   *pgxpool.Pool
	slotName    string
	publication string
	processor   *MessageProcessor
	log         *slog.Logger

	closeCh   chan struct{}
	closeOnce sync.Once
	streamWg  sync.WaitGroup

	// confirmedLSN is the highest LSN that a downstream consumer has reported
	// as durably stored, and therefore the only position safe to acknowledge to
	// Postgres as flushed. It is updated via ConfirmLSN and read (atomically)
	// when building the standby status update.
	confirmedLSN atomic.Uint64
}

// ConfirmLSN records that everything up to and including lsn has been durably
// stored downstream (published and checkpointed). It advances the flush
// position monotonically; a lower or equal lsn is ignored so the acknowledged
// position never moves backwards.
func (s *WalStreamer) ConfirmLSN(lsn pglogrepl.LSN) {
	for {
		cur := s.confirmedLSN.Load()
		if uint64(lsn) <= cur {
			return
		}
		if s.confirmedLSN.CompareAndSwap(cur, uint64(lsn)) {
			return
		}
	}
}

// flushLSN is the position reported to Postgres as durably flushed. It is the
// last confirmed (stored) LSN — never an in-flight transaction's position.
func (s *WalStreamer) flushLSN() pglogrepl.LSN {
	return pglogrepl.LSN(s.confirmedLSN.Load())
}

type TxGroup struct {
	CommitLSN  pglogrepl.LSN
	CommitTime time.Time
	XID        uint32
	Changes    []Change
	Tables     map[string]bool
	// ReceivedAt is the host-clock instant this process finished reading the
	// transaction off the replication stream — the commit message that closed
	// the group. It is the start of the source's own turn and exists so a
	// consumer can time the step from "record in hand" to "reconstruction
	// started" against something it actually observed, rather than stamping
	// both ends at the same moment and reporting a zero it never measured.
	// Distinct from CommitTime, which is the database's clock.
	ReceivedAt time.Time
}

type ChangeType byte

const (
	Insert ChangeType = 'I'
	Update ChangeType = 'U'
	Delete ChangeType = 'D'
	// Truncate is one relation of a TRUNCATE. A single TRUNCATE statement over
	// several tables arrives as consecutive Truncate changes, one per table,
	// in the order pgoutput lists them.
	Truncate ChangeType = 'T'
)

// ColumnState says what a tuple carries for one column. The apply needs the
// three cases apart; Columns alone conflates the last two.
type ColumnState uint8

const (
	// ColumnValue: the column has the value in Columns (text format).
	ColumnValue ColumnState = iota
	// ColumnNull: the column is NULL.
	ColumnNull
	// ColumnUnchanged: an UPDATE left a TOASTed value untouched and pgoutput
	// sent the unchanged-toast-datum marker instead of the value. The value
	// is not in the WAL; whoever holds the previous row keeps it.
	ColumnUnchanged
)

type Change struct {
	Type  ChangeType
	Table string
	// Columns holds the value of every column the tuple carries one for, in
	// text format. NULLs and unchanged TOAST values are absent; States tells
	// them apart. For a DELETE it is the old tuple: the key columns under
	// REPLICA IDENTITY DEFAULT, every column under FULL.
	Columns map[string][]byte
	// States has an entry for every column of the tuple.
	States map[string]ColumnState
	// OldColumns is the old tuple of an UPDATE, present only when pgoutput
	// sends one: the key changed, or the table has REPLICA IDENTITY FULL. Nil
	// otherwise. Same encoding as Columns.
	OldColumns map[string][]byte
	// Unchanged is set by the replica engine on an UPDATE that leaves its
	// row's content as the replica held it before the commit, where the
	// engine still hands the change to the derivers: in a commit with a
	// DELETE, which keeps every change for placement, and on a root-table
	// row. A deriver may place an element through such a change but must
	// not report it as a change.
	Unchanged bool
}

type WalStreamerConfig struct {
	ReplURI     string
	QueryURI    string
	SlotName    string
	Publication string
	Logger      *slog.Logger
}

func NewWalStreamer(ctx context.Context, cfg WalStreamerConfig) (*WalStreamer, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	replConn, err := connectReplication(ctx, cfg.ReplURI)
	if err != nil {
		return nil, fmt.Errorf("cdc: replication connect: %w", err)
	}

	// IDENTIFY_SYSTEM fails fast when the DSN did not open a replication
	// connection (see ReplicationURI), before anything depends on it.
	if _, err := pglogrepl.IdentifySystem(ctx, replConn); err != nil {
		_ = replConn.Close(ctx)
		return nil, fmt.Errorf("cdc: identify system: %w", err)
	}

	queryPool, err := pgxpool.New(ctx, cfg.QueryURI)
	if err != nil {
		_ = replConn.Close(ctx)
		return nil, fmt.Errorf("cdc: query pool: %w", err)
	}

	return &WalStreamer{
		replConn:    replConn,
		queryPool:   queryPool,
		slotName:    cfg.SlotName,
		publication: cfg.Publication,
		processor:   NewMessageProcessor(logger),
		log:         logger,
		closeCh:     make(chan struct{}),
	}, nil
}

// EnsureReplicaIdentityFull sets REPLICA IDENTITY FULL on the given tables if
// they don't have it yet. With the default replica identity a DELETE's WAL
// record carries only the old primary key, which is not enough to resolve the
// deleted row to its business identifiers; FULL makes delete tuples
// self-describing. The pre-check avoids re-running the ALTER (and taking its
// ACCESS EXCLUSIVE lock) on every restart.
func (s *WalStreamer) EnsureReplicaIdentityFull(ctx context.Context, tables ...string) error {
	for _, table := range tables {
		var ident string
		err := s.queryPool.QueryRow(ctx,
			`SELECT relreplident::text FROM pg_class WHERE oid = to_regclass($1)`,
			table,
		).Scan(&ident)
		if err != nil {
			return fmt.Errorf("cdc: check replica identity of %q: %w", table, err)
		}
		if ident == "f" {
			continue
		}
		sql := fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", table)
		if _, err := s.replConn.Exec(ctx, sql).ReadAll(); err != nil {
			return fmt.Errorf("cdc: set replica identity full on %q: %w", table, err)
		}
		s.log.Info("cdc: replica identity set to FULL", "table", table)
	}
	return nil
}

func (s *WalStreamer) Stream(ctx context.Context, startLSN pglogrepl.LSN, handler func(TxGroup) error) error {
	s.streamWg.Add(1)
	defer s.streamWg.Done()
	defer s.replConn.Close(context.Background())

	// Until a change is confirmed as stored, the safe flush position is the
	// point we are resuming from — reporting anything ahead of it could let
	// Postgres recycle WAL we still need to replay after a restart.
	s.ConfirmLSN(startLSN)

	opts := pglogrepl.StartReplicationOptions{
		PluginArgs: []string{
			"proto_version '1'",
			fmt.Sprintf("publication_names '%s'", s.publication),
		},
	}
	if err := pglogrepl.StartReplication(ctx, s.replConn, s.slotName, startLSN, opts); err != nil {
		return fmt.Errorf("cdc: start replication: %w", err)
	}

	nextStandbyUpdate := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.closeCh:
			return nil
		default:
		}

		msg, err := s.replConn.ReceiveMessage(ctx)
		if err != nil {
			return fmt.Errorf("cdc: receive message: %w", err)
		}

		switch m := msg.(type) {
		case *pgproto3.CopyData:
			if err := s.handleCopyData(ctx, m.Data, handler); err != nil {
				return err
			}

		case *pgproto3.NotificationResponse:
			s.log.Debug("cdc: notification", "channel", m.Channel, "payload", m.Payload)
		}

		if time.Since(nextStandbyUpdate) > 10*time.Second {
			if err := s.sendStandbyUpdate(ctx); err != nil {
				s.log.Warn("cdc: standby update failed", "error", err)
			}
			nextStandbyUpdate = time.Now()
		}
	}
}

func (s *WalStreamer) handleCopyData(ctx context.Context, data []byte, handler func(TxGroup) error) error {
	if len(data) == 0 {
		return nil
	}

	switch data[0] {
	case pglogrepl.XLogDataByteID:
		// A WAL message that cannot be read stops the stream. Skipping it
		// would drop a row change from its commit: the replica would apply
		// the commit without it, diverge from the primary, and emit no event
		// for the row, all silently. Stopping lets the slot redeliver the
		// commit after a restart, and a message that never parses keeps the
		// adapter down loudly instead.
		walData := data[1:]
		if len(walData) <= 24 {
			return fmt.Errorf("cdc: XLogData of %d bytes carries no pgoutput message", len(walData))
		}
		payload := walData[24:]

		msg, err := pglogrepl.Parse(payload)
		if err != nil {
			return fmt.Errorf("cdc: parse pgoutput message of type %q: %w", payload[0], err)
		}

		if err := s.handleMessage(ctx, msg, handler); err != nil {
			return err
		}

	case pglogrepl.PrimaryKeepaliveMessageByteID:
		pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			s.log.Warn("cdc: parse keepalive", "error", err)
			return nil
		}
		if pkm.ReplyRequested {
			if err := s.sendStandbyUpdate(ctx); err != nil {
				return fmt.Errorf("cdc: send keepalive reply: %w", err)
			}
		}
	}
	return nil
}

func (s *WalStreamer) handleMessage(ctx context.Context, msg pglogrepl.Message, handler func(TxGroup) error) error {
	group, err := s.processor.Process(msg)
	if err != nil {
		return err
	}
	if group != nil {
		return handler(*group)
	}
	return nil
}

func (s *WalStreamer) sendStandbyUpdate(ctx context.Context) error {
	ssu := pglogrepl.StandbyStatusUpdate{
		WALWritePosition: s.flushLSN(),
	}
	return pglogrepl.SendStandbyStatusUpdate(ctx, s.replConn, ssu)
}

func (s *WalStreamer) Close() {
	s.closeOnce.Do(func() {
		close(s.closeCh)

		// Set a short read deadline on the underlying TCP connection so
		// ReceiveMessage (blocked inside pgconn) returns promptly.  This
		// lets the Stream goroutine exit close replConn itself, avoiding
		// the data race between Close and ReceiveMessage on shared PgConn
		// state (a pgx library issue).
		if conn := s.replConn.Conn(); conn != nil {
			_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		}

		// Stream owns replConn and closes it via its own defer.  Wait
		// for it to finish before proceeding.
		done := make(chan struct{})
		go func() {
			s.streamWg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}

		// If Stream never ran, close replConn here.
		if s.replConn != nil && !s.replConn.IsClosed() {
			_ = s.replConn.Close(context.Background())
		}
		if s.queryPool != nil {
			s.queryPool.Close()
		}
	})
}
