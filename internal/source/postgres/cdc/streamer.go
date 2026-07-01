package cdc

import (
	"context"
	"fmt"
	"log/slog"
	"time"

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
}

type TxGroup struct {
	BeginLSN   pglogrepl.LSN
	CommitLSN  pglogrepl.LSN
	CommitTime time.Time
	XID        uint32
	Changes    []Change
	Tables     map[string]bool
}

type ChangeType byte

const (
	Insert ChangeType = 'I'
	Update ChangeType = 'U'
	Delete ChangeType = 'D'
)

type Change struct {
	Type    ChangeType
	Table   string
	Columns map[string][]byte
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
	}, nil
}

func (s *WalStreamer) QueryPool() *pgxpool.Pool {
	return s.queryPool
}

func (s *WalStreamer) CreateSlot(ctx context.Context) error {
	_, err := pglogrepl.CreateReplicationSlot(ctx, s.replConn, s.slotName, "pgoutput",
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

func (s *WalStreamer) DropSlot(ctx context.Context) error {
	return pglogrepl.DropReplicationSlot(ctx, s.replConn, s.slotName,
		pglogrepl.DropReplicationSlotOptions{Wait: true},
	)
}

func (s *WalStreamer) CreatePublication(ctx context.Context) error {
	sql := fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", s.publication, commaSep(s.tables))
	_, err := s.replConn.Exec(ctx, sql).ReadAll()
	if err != nil {
		return fmt.Errorf("cdc: create publication %q: %w", s.publication, err)
	}
	return nil
}

func (s *WalStreamer) DropPublication(ctx context.Context) error {
	_, err := s.replConn.Exec(ctx, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s", s.publication)).ReadAll()
	return err
}

func (s *WalStreamer) Stream(ctx context.Context, startLSN pglogrepl.LSN, handler func(TxGroup) error) error {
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
	var writePos pglogrepl.LSN
	if s.processor.Current != nil {
		writePos = s.processor.Current.BeginLSN
	}
	ssu := pglogrepl.StandbyStatusUpdate{
		WALWritePosition: writePos,
	}
	return pglogrepl.SendStandbyStatusUpdate(ctx, s.replConn, ssu)
}

func (s *WalStreamer) Close() {
	if s.replConn != nil {
		_ = s.replConn.Close(context.Background())
	}
	if s.queryPool != nil {
		s.queryPool.Close()
	}
}

func commaSep(items []string) string {
	result := ""
	for i, item := range items {
		if i > 0 {
			result += ", "
		}
		result += item
	}
	return result
}
