package cdc

import (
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
// when a CommitMessage finalises a transaction. Returns nil otherwise.
func (p *MessageProcessor) Process(msg pglogrepl.Message) *TxGroup {
	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		p.relations.Add(m)

	case *pglogrepl.BeginMessage:
		p.Current = &TxGroup{
			BeginLSN: m.FinalLSN,
			XID:      m.Xid,
			Tables:   make(map[string]bool),
		}

	case *pglogrepl.CommitMessage:
		group := p.Current
		if group == nil {
			return nil
		}
		p.Current = nil
		group.CommitLSN = m.CommitLSN
		group.CommitTime = m.CommitTime
		// The transaction is complete here and nowhere earlier: pgoutput streams
		// it message by message, and only the commit makes it a unit the source
		// can reconstruct. Stamping the host clock at that point gives the
		// handler a real "record in hand" instant to time against.
		group.ReceivedAt = time.Now()
		return group

	case *pglogrepl.InsertMessage:
		if p.Current == nil {
			return nil
		}
		ch := p.parseChange(Insert, m.RelationID, m.Tuple)
		if ch != nil {
			p.Current.Changes = append(p.Current.Changes, *ch)
			p.Current.Tables[ch.Table] = true
		}

	case *pglogrepl.UpdateMessage:
		if p.Current == nil {
			return nil
		}
		tuple := m.NewTuple
		if tuple == nil {
			tuple = m.OldTuple
		}
		ch := p.parseChange(Update, m.RelationID, tuple)
		if ch != nil {
			if m.NewTuple != nil && m.OldTuple != nil {
				if old := p.parseChange(Update, m.RelationID, m.OldTuple); old != nil {
					ch.OldColumns = old.Columns
				}
			}
			p.Current.Changes = append(p.Current.Changes, *ch)
			p.Current.Tables[ch.Table] = true
		}

	case *pglogrepl.TruncateMessage:
		if p.Current == nil {
			return nil
		}
		for _, oid := range m.RelationIDs {
			rel, ok := p.relations.Get(oid)
			if !ok {
				p.log.Warn("cdc: unknown relation OID in TRUNCATE, skipping", "oid", oid)
				continue
			}
			p.log.Warn("cdc: TRUNCATE in the stream", "table", rel.Name, "xid", p.Current.XID)
			p.Current.Changes = append(p.Current.Changes, Change{Type: Truncate, Table: rel.Name})
			p.Current.Tables[rel.Name] = true
		}

	case *pglogrepl.DeleteMessage:
		if p.Current == nil {
			return nil
		}
		ch := p.parseChange(Delete, m.RelationID, m.OldTuple)
		if ch != nil {
			p.Current.Changes = append(p.Current.Changes, *ch)
			p.Current.Tables[ch.Table] = true
		}
	}
	return nil
}

func (p *MessageProcessor) Relations() *RelationCache {
	return p.relations
}

func (p *MessageProcessor) parseChange(ct ChangeType, relationID uint32, tuple *pglogrepl.TupleData) *Change {
	if tuple == nil {
		return nil
	}
	rel, ok := p.relations.Get(relationID)
	if !ok {
		p.log.Warn("cdc: unknown relation OID, skipping", "oid", relationID)
		return nil
	}

	cols := make(map[string][]byte)
	states := make(map[string]ColumnState, len(tuple.Columns))
	for i, col := range tuple.Columns {
		if i >= len(rel.Columns) {
			break
		}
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
	}
}
