package cdc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

type WalStreamer struct {
	replConn    *pgconn.PgConn
	queryPool   *pgxpool.Pool
	sysID       pglogrepl.IdentifySystemResult
	slotName    string
	publication string
	tables      []string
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
	BeginLSN   pglogrepl.LSN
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
}

type WalStreamerConfig struct {
	ReplURI     string
	QueryURI    string
	SlotName    string
	Publication string
	Tables      []string
	Logger      *slog.Logger
}

func NewWalStreamer(ctx context.Context, cfg WalStreamerConfig) (*WalStreamer, error) {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	replConn, err := pgconn.Connect(ctx, cfg.ReplURI)
	if err != nil {
		return nil, fmt.Errorf("cdc: replication connect: %w", err)
	}

	sysID, err := pglogrepl.IdentifySystem(ctx, replConn)
	if err != nil {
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
		sysID:       sysID,
		slotName:    cfg.SlotName,
		publication: cfg.Publication,
		tables:      cfg.Tables,
		processor:   NewMessageProcessor(logger),
		log:         logger,
		closeCh:     make(chan struct{}),
	}, nil
}

func (s *WalStreamer) QueryPool() *pgxpool.Pool {
	return s.queryPool
}

func (s *WalStreamer) CreateSlot(ctx context.Context) error {
	// A persistent slot is meant to outlive process restarts. After an unclean
	// shutdown the slot still exists, so creation must be idempotent — otherwise
	// startup fails with "slot already exists" and the process crash-loops.
	exists, walStatus, err := s.slotStatus(ctx)
	if err != nil {
		return fmt.Errorf("cdc: check slot %q: %w", s.slotName, err)
	}
	if exists {
		// An invalidated slot still appears in pg_replication_slots, so
		// "it exists" is not enough to decide it can be resumed from: the WAL
		// it needed is gone, and with it every change committed since the last
		// confirmed position.
		//
		// This is not the difference between silent loss and detection —
		// StartReplication would refuse a lost slot too ("can no longer get
		// changes from replication slot"). It is the difference between failing
		// at the seam that can explain the failure and failing several steps
		// later with a message about replication internals. Checking here also
		// keeps the recovery decision with an operator: dropping and
		// re-creating the slot is the one move that *would* skip the gap in
		// silence, because replication then resumes from the new slot's
		// restart_lsn while the checkpoint still claims continuity.
		if walStatus == walStatusLost {
			return fmt.Errorf(
				"cdc: replication slot %q was invalidated by the server (wal_status=%s): "+
					"the WAL it required has been recycled, so changes committed since the last "+
					"confirmed position cannot be recovered from the log. Resuming would report a "+
					"gap as an uninterrupted stream. Re-seed consumers from the current repository "+
					"state, then drop and re-create the slot",
				s.slotName, walStatus)
		}
		// Past max_slot_wal_keep_size the segments are no longer reserved and
		// the next checkpoint may remove them. Still readable, but one
		// checkpoint away from the case above.
		if walStatus == walStatusUnreserved {
			s.log.Warn("cdc: replication slot is no longer reserved and may be invalidated by the next checkpoint",
				"slot", s.slotName, "wal_status", walStatus)
		}
		s.log.Info("cdc: reusing existing replication slot", "slot", s.slotName, "wal_status", walStatus)
		return nil
	}

	_, err = pglogrepl.CreateReplicationSlot(ctx, s.replConn, s.slotName, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{
			Temporary: false,
			Mode:      pglogrepl.LogicalReplication,
		},
	)
	if err != nil {
		return fmt.Errorf("cdc: create slot %q: %w", s.slotName, err)
	}
	return nil
}

// wal_status values of pg_replication_slots that the adapter reacts to.
// "reserved" and "extended" are healthy; the two below are not.
const (
	// walStatusUnreserved: the slot's WAL exceeds max_slot_wal_keep_size and is
	// no longer reserved — still present, but removable at the next checkpoint.
	walStatusUnreserved = "unreserved"
	// walStatusLost: the WAL is gone and the slot is invalidated.
	walStatusLost = "lost"
)

// slotStatus reports whether the slot exists and, if it does, the server's
// view of its WAL retention. wal_status is NULL for a slot that has not
// reserved any WAL yet (no restart_lsn and not invalidated); that scans into
// the empty string and is treated as "nothing to complain about".
func (s *WalStreamer) slotStatus(ctx context.Context) (bool, string, error) {
	var walStatus *string
	err := s.queryPool.QueryRow(ctx,
		`SELECT wal_status FROM pg_replication_slots WHERE slot_name = $1`,
		s.slotName,
	).Scan(&walStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	if walStatus == nil {
		return true, "", nil
	}
	return true, *walStatus, nil
}

func (s *WalStreamer) DropSlot(ctx context.Context) error {
	return pglogrepl.DropReplicationSlot(ctx, s.replConn, s.slotName,
		pglogrepl.DropReplicationSlotOptions{Wait: true},
	)
}

func (s *WalStreamer) CreatePublication(ctx context.Context) error {
	// Like the slot, a publication left behind by a previous run must be reused
	// rather than re-created (CREATE PUBLICATION has no IF NOT EXISTS), so that
	// restart after an unclean shutdown does not fail with "already exists".
	exists, err := s.publicationExists(ctx)
	if err != nil {
		return fmt.Errorf("cdc: check publication %q: %w", s.publication, err)
	}
	if exists {
		s.log.Info("cdc: reusing existing publication", "publication", s.publication)
		return s.reconcilePublicationTables(ctx)
	}

	sql := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", s.publication, strings.Join(s.tables, ", "))
	if _, err := s.replConn.Exec(ctx, sql).ReadAll(); err != nil {
		return fmt.Errorf("cdc: create publication %q: %w", s.publication, err)
	}
	return nil
}

// reconcilePublicationTables aligns a reused publication's table set with the
// configured one. A publication created by an older adapter version can cover
// fewer tables; silently reusing it would mean changes on the newly monitored
// tables never reach the slot — the adapter would run cleanly but drop them.
func (s *WalStreamer) reconcilePublicationTables(ctx context.Context) error {
	rows, err := s.queryPool.Query(ctx,
		`SELECT tablename FROM pg_publication_tables WHERE pubname = $1`,
		s.publication,
	)
	if err != nil {
		return fmt.Errorf("cdc: read publication %q tables: %w", s.publication, err)
	}
	defer rows.Close()

	var existing []string
	for rows.Next() {
		var t string
		if err := rows.Scan(&t); err != nil {
			return fmt.Errorf("cdc: scan publication table: %w", err)
		}
		existing = append(existing, t)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("cdc: iterate publication tables: %w", err)
	}

	if sameTableSet(existing, s.tables) {
		return nil
	}

	sql := fmt.Sprintf("ALTER PUBLICATION %s SET TABLE %s", s.publication, strings.Join(s.tables, ", "))
	if _, err := s.replConn.Exec(ctx, sql).ReadAll(); err != nil {
		return fmt.Errorf("cdc: alter publication %q: %w", s.publication, err)
	}
	s.log.Info("cdc: publication table set reconciled",
		"publication", s.publication, "was", len(existing), "now", len(s.tables))
	return nil
}

// sameTableSet reports whether both slices contain the same table names,
// ignoring order.
func sameTableSet(a, b []string) bool {
	set := make(map[string]bool, len(a))
	for _, t := range a {
		set[t] = true
	}
	for _, t := range b {
		if !set[t] {
			return false
		}
		delete(set, t)
	}
	return len(set) == 0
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

func (s *WalStreamer) publicationExists(ctx context.Context) (bool, error) {
	var exists bool
	err := s.queryPool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`,
		s.publication,
	).Scan(&exists)
	return exists, err
}

func (s *WalStreamer) DropPublication(ctx context.Context) error {
	_, err := s.replConn.Exec(ctx, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", s.publication)).ReadAll()
	return err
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
		walData := data[1:]
		if len(walData) < 24 {
			return nil
		}
		payload := walData[24:]

		msg, err := pglogrepl.Parse(payload)
		if err != nil {
			s.log.Warn("cdc: parse pgoutput message", "error", err)
			return nil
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
	group := s.processor.Process(msg)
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
