package cdc

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pglogrepl"
)

// MessageProcessor accumulates pgoutput messages into completed TxGroups.
type MessageProcessor struct {
	relations *RelationCache
	Current   *TxGroup
	log       *slog.Logger
}

func NewMessageProcessor(logger *slog.Logger) *MessageProcessor {
	if logger == nil {
		logger = slog.Default()
	}
	return &MessageProcessor{
		relations: NewRelationCache(),
		log:       logger,
	}
}

// Process handles one pglogrepl.Message and returns a completed TxGroup
// when a CommitMessage finalises a transaction, nil otherwise.
//
// A row change it cannot map to a known relation is an error, not a skip:
// dropping it would let the commit reach the replica without that row, and
// the replica would diverge and emit no event for it, silently. pgoutput
// sends a relation's description before its first change in every session
// and again after DDL, so the error means a broken stream.
func (p *MessageProcessor) Process(msg pglogrepl.Message) (*TxGroup, error) {
	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		p.relations.Add(m)

	case *pglogrepl.BeginMessage:
		p.Current = &TxGroup{
			XID:    m.Xid,
			Tables: make(map[string]bool),
		}

	case *pglogrepl.CommitMessage:
		group := p.Current
		if group == nil {
			return nil, nil
		}
		p.Current = nil
		group.CommitLSN = m.CommitLSN
		group.CommitTime = m.CommitTime
		// The transaction is complete here and nowhere earlier: pgoutput streams
		// it message by message, and only the commit makes it a unit the source
		// can reconstruct. Stamping the host clock at that point gives the
		// handler a real "record in hand" instant to time against.
		group.ReceivedAt = time.Now()
		return group, nil

	case *pglogrepl.InsertMessage:
		if p.Current == nil {
			return nil, nil
		}
		ch, err := p.parseChange(Insert, m.RelationID, m.Tuple)
		if err != nil {
			return nil, err
		}
		if ch != nil {
			p.Current.Changes = append(p.Current.Changes, *ch)
			p.Current.Tables[ch.Table] = true
		}

	case *pglogrepl.UpdateMessage:
		if p.Current == nil {
			return nil, nil
		}
		tuple := m.NewTuple
		if tuple == nil {
			tuple = m.OldTuple
		}
		ch, err := p.parseChange(Update, m.RelationID, tuple)
		if err != nil {
			return nil, err
		}
		if ch != nil {
			if m.NewTuple != nil && m.OldTuple != nil {
				old, err := p.parseChange(Update, m.RelationID, m.OldTuple)
				if err != nil {
					return nil, err
				}
				if old != nil {
					ch.OldColumns = old.Columns
				}
			}
			p.Current.Changes = append(p.Current.Changes, *ch)
			p.Current.Tables[ch.Table] = true
		}

	case *pglogrepl.TruncateMessage:
		if p.Current == nil {
			return nil, nil
		}
		for _, oid := range m.RelationIDs {
			rel, ok := p.relations.Get(oid)
			if !ok {
				return nil, fmt.Errorf("cdc: TRUNCATE of unknown relation OID %d in xid %d", oid, p.Current.XID)
			}
			p.log.Warn("cdc: TRUNCATE in the stream", "table", rel.Name, "xid", p.Current.XID)
			p.Current.Changes = append(p.Current.Changes, Change{Type: Truncate, Table: rel.Name})
			p.Current.Tables[rel.Name] = true
		}

	case *pglogrepl.DeleteMessage:
		if p.Current == nil {
			return nil, nil
		}
		ch, err := p.parseChange(Delete, m.RelationID, m.OldTuple)
		if err != nil {
			return nil, err
		}
		if ch != nil {
			p.Current.Changes = append(p.Current.Changes, *ch)
			p.Current.Tables[ch.Table] = true
		}
	}
	return nil, nil
}

func (p *MessageProcessor) Relations() *RelationCache {
	return p.relations
}

func (p *MessageProcessor) parseChange(ct ChangeType, relationID uint32, tuple *pglogrepl.TupleData) (*Change, error) {
	if tuple == nil {
		return nil, nil
	}
	rel, ok := p.relations.Get(relationID)
	if !ok {
		return nil, fmt.Errorf("cdc: %c on unknown relation OID %d", ct, relationID)
	}
	if len(tuple.Columns) > len(rel.Columns) {
		return nil, fmt.Errorf("cdc: %c on %s carries %d columns, its relation message %d",
			ct, rel.Name, len(tuple.Columns), len(rel.Columns))
	}

	cols := make(map[string][]byte)
	states := make(map[string]ColumnState, len(tuple.Columns))
	for i, col := range tuple.Columns {
		name := rel.Columns[i].Name
		switch col.DataType {
		case pglogrepl.TupleDataTypeNull:
			states[name] = ColumnNull
		case pglogrepl.TupleDataTypeToast:
			states[name] = ColumnUnchanged
		default:
			states[name] = ColumnValue
			cols[name] = col.Data
		}
	}

	return &Change{
		Type:    ct,
		Table:   rel.Name,
		Columns: cols,
		States:  states,
	}, nil
}
