package replica

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// No event for unchanged content.
//
// BaSyx Go writes a row even when its content stays the same: a PATCH of the
// value a property already holds is an UPDATE of property_element, and a
// re-import of a preconfiguration file it already loaded is an UPDATE of
// every concept_description row (both measured on 1.1.6). Each such UPDATE
// also stamps db_updated_at. Without a comparison every one of them becomes
// an event that tells the consumer nothing.
//
// The replica holds each row as it stood before the commit, so the check
// needs no store of its own: before a commit is applied, every UPDATE that
// leaves its row's content as the replica holds it is set aside, and the
// derivers resolve and derive from the rest. A root none of whose changes is
// left produces no event. The commit itself is still applied in full, and
// its position still advances with the batch, so nothing about delivery
// changes: the decision is made inside the replica transaction, from the
// state that transaction reads, and a redelivered commit reaches the same
// answer.
//
// Every doubt resolves towards an event. A change counts as a change unless
// it is an UPDATE whose key stays the same, whose row the commit touches
// only once, whose row the replica holds, and whose every content column
// reads the same as the replica's after both are cast to the column's type
// and back to text. That last step compares what the database would store
// (a jsonb's key order, say, is not content) without letting typed equality
// call 1.0 and 1.00 the same number, which a REST client would see apart.

// bookkeepingColumns are maintained by BaSyx Go's triggers on almost every
// table, and no event reads them: a write that changes only these leaves
// the content unchanged.
var bookkeepingColumns = map[string]bool{
	"db_created_at":             true,
	"db_updated_at":             true,
	"administration_created_at": true,
	"administration_updated_at": true,
}

// rootTables hold one row per root entity. The derivers classify a commit by
// whether it writes such a row (a submodel-level event rather than element
// events, for instance), so an unchanged change on one is only set aside
// when the whole commit leaves content unchanged; otherwise it stays, and
// the commit is classified as before.
//
// concept_description is not among them: its deriver classifies each row on
// its own and reads no side table, so an unchanged concept description in a
// commit that changes another (one preconfiguration file per transaction)
// is simply dropped. An unchanged submodel or shell row in a commit that
// changes something under another submodel or shell still yields that
// root's event (unmeasured how often); the event errs on the side of
// delivery.
var rootTables = map[string]bool{
	"aas":      true,
	"submodel": true,
}

// Unchanged returns the indexes of the changes that leave their row's
// content as the replica holds it now, i.e. before the commit is applied.
// It must run on the replica transaction's connection, before Apply.
func (a *Applier) Unchanged(ctx context.Context, conn *pgconn.PgConn, changes []cdc.Change) (map[int]bool, error) {
	// A row the commit touches more than once (insert then update, two
	// updates) is judged a change: only its first change could be compared
	// with the replica.
	touches := map[string]int{}
	keys := make([]string, len(changes))
	for i, ch := range changes {
		if ch.Type == cdc.Truncate || Excluded(ch.Table) {
			continue
		}
		m, err := a.tableMeta(ctx, conn, ch.Table)
		if err != nil {
			return nil, err
		}
		k, ok := rowKey(m, ch)
		if !ok {
			continue
		}
		keys[i] = ch.Table + "\x00" + k
		touches[keys[i]]++
	}

	var (
		batch      pgconn.Batch
		queued     []int
		unchanged  = map[int]bool{}
		candidates int
	)
	for i, ch := range changes {
		if ch.Type != cdc.Update || keys[i] == "" || touches[keys[i]] != 1 || keyChanged(ch, a.metaCached(ch.Table)) {
			continue
		}
		candidates++
		m := a.metaCached(ch.Table)
		sql, params, any := buildCompare(ch.Table, m, ch)
		if !any {
			// Only bookkeeping columns or TOAST-unchanged values: nothing of
			// the content is written. Apply still checks the row exists.
			unchanged[i] = true
			continue
		}
		batch.ExecParams(sql, params, nil, nil, nil)
		queued = append(queued, i)
	}
	if len(queued) == 0 {
		return unchanged, nil
	}
	results, err := conn.ExecBatch(ctx, &batch).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("replica: compare %d updates with the replica: %w", len(queued), err)
	}
	if len(results) != len(queued) {
		return nil, fmt.Errorf("replica: compare: %d results for %d updates", len(results), len(queued))
	}
	for j, res := range results {
		// No row: the replica lacks it, and Apply reports the divergence.
		if len(res.Rows) == 1 && string(res.Rows[0][0]) == "t" {
			unchanged[queued[j]] = true
		}
	}
	return unchanged, nil
}

// emptyEquivalent reports whether a column holds one of BaSyx Go's payload
// lists (jsonb columns named *_payload: description, displayName,
// qualifiers, extensions, ...), whose absence BaSyx writes as NULL, JSON
// null, [] or {} alike. Its read path renders all four as "not set", so a
// write that only switches between them leaves the content unchanged; a
// container PUT does exactly that to the element's payload row.
func emptyEquivalent(name, typ string) bool {
	return typ == "jsonb" && strings.HasSuffix(name, "_payload")
}

// emptyAsNull renders the text of a jsonb expression with null, [] and {}
// as SQL NULL.
func emptyAsNull(expr string) string {
	return fmt.Sprintf("NULLIF(NULLIF(NULLIF(%s, 'null'), '[]'), '{}')", expr)
}

func (a *Applier) metaCached(table string) *tableMeta {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.meta[table]
}

// rowKey renders the primary key a change addresses: the old key of an
// UPDATE or DELETE where the tuple carries one, the new key otherwise.
func rowKey(m *tableMeta, ch cdc.Change) (string, bool) {
	parts := make([]string, len(m.pk))
	for i, k := range m.pk {
		v, ok := ch.OldColumns[k]
		if !ok {
			v, ok = ch.Columns[k]
		}
		if !ok {
			return "", false
		}
		parts[i] = string(v)
	}
	return strings.Join(parts, "\x00"), true
}

// keyChanged reports whether an UPDATE moves its row to another key.
func keyChanged(ch cdc.Change, m *tableMeta) bool {
	if m == nil {
		return true
	}
	for _, k := range m.pk {
		old, ok := ch.OldColumns[k]
		if ok && string(old) != string(ch.Columns[k]) {
			return true
		}
	}
	return false
}

// buildCompare returns a query that yields one row, true when every content
// column the UPDATE writes reads the same as the replica's, and no row when
// the replica lacks the key. any is false when the UPDATE writes no content
// column at all.
func buildCompare(table string, m *tableMeta, ch cdc.Change) (sql string, params [][]byte, any bool) {
	var conds []string
	for _, name := range sortedKeys(ch.States) {
		st := ch.States[name]
		if st == cdc.ColumnUnchanged || bookkeepingColumns[name] || !m.cols[name] {
			continue
		}
		var v []byte
		if st == cdc.ColumnValue {
			v = ch.Columns[name]
		}
		params = append(params, v)
		col := pgx.Identifier{name}.Sanitize()
		if emptyEquivalent(name, m.types[name]) {
			conds = append(conds, fmt.Sprintf("%s IS NOT DISTINCT FROM %s",
				emptyAsNull(col+"::text"), emptyAsNull(fmt.Sprintf("($%d::jsonb)::text", len(params)))))
			continue
		}
		conds = append(conds, fmt.Sprintf("%s::text IS NOT DISTINCT FROM ($%d::%s)::text", col, len(params), m.types[name]))
	}
	if len(conds) == 0 {
		return "", nil, false
	}
	where := make([]string, len(m.pk))
	for i, k := range m.pk {
		v, ok := ch.OldColumns[k]
		if !ok {
			v = ch.Columns[k]
		}
		params = append(params, v)
		where[i] = fmt.Sprintf("%s = $%d", pgx.Identifier{k}.Sanitize(), len(params))
	}
	return fmt.Sprintf("SELECT %s FROM %s WHERE %s", strings.Join(conds, " AND "),
		pgx.Identifier{table}.Sanitize(), strings.Join(where, " AND ")), params, true
}

// withoutUnchanged returns tg without the changes Unchanged set aside, for
// the derivers, and whether anything of the commit's content is left. A
// root-table change stays unless nothing is left at all (see rootTables).
//
// A commit with a DELETE keeps every change: a delete always emits, and the
// derivers may place a deleted row through another row of the same commit
// (a key-only delete tuple names no owner). The unchanged ones are marked
// (cdc.Change.Unchanged), so a deriver that reports at element granularity
// does not report them; so is an unchanged root-table row that stays.
func withoutUnchanged(tg cdc.TxGroup, unchanged map[int]bool) (cdc.TxGroup, bool) {
	if len(unchanged) == 0 {
		return tg, true
	}
	for _, ch := range tg.Changes {
		if ch.Type == cdc.Delete && !Excluded(ch.Table) {
			return markUnchanged(tg, unchanged), true
		}
	}
	left := 0
	for i, ch := range tg.Changes {
		if !unchanged[i] && ch.Type != cdc.Truncate && !Excluded(ch.Table) {
			left++
		}
	}
	if left == 0 {
		return tg, false
	}
	out := tg
	out.Changes = make([]cdc.Change, 0, len(tg.Changes))
	out.Tables = make(map[string]bool, len(tg.Tables))
	for i, ch := range tg.Changes {
		if unchanged[i] {
			if !rootTables[ch.Table] {
				continue
			}
			ch.Unchanged = true
		}
		out.Changes = append(out.Changes, ch)
		out.Tables[ch.Table] = true
	}
	return out, true
}

// markUnchanged returns tg with every change kept and the unchanged ones
// marked (cdc.Change.Unchanged), on a copy: the apply still needs the
// commit as it came.
func markUnchanged(tg cdc.TxGroup, unchanged map[int]bool) cdc.TxGroup {
	out := tg
	out.Changes = make([]cdc.Change, len(tg.Changes))
	for i, ch := range tg.Changes {
		ch.Unchanged = unchanged[i]
		out.Changes[i] = ch
	}
	return out
}
