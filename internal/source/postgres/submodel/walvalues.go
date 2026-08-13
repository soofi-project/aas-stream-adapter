package submodel

import (
	"strconv"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
)

// The reconstruction reads the changed element back out of the database, and
// that read is not free of consequence: it happens when the adapter gets to the
// event, not when the commit happened. If another write lands in between, the
// re-read returns *that* write's value and the event carries it — one commit's
// value published twice, another's never.
//
// This is the same defect the paper attributes to in-request dual-write
// publishers, which write, read back, and publish what they read. Measured on
// the commit-to-broker run it costs ~0.5% of commits at 500 writes, and it does
// not need concurrency: a single writer issuing the next PATCH as soon as the
// previous returns is enough, because the race is against the *next write*, not
// against another writer.
//
// The value does not have to be re-read, though. pgoutput already delivers it:
// the UPDATE tuple of the detail row carries the new column values of exactly
// the transaction that produced them. What the re-read is genuinely needed for
// is *structure* — which elements exist, how they nest, their idShorts — and
// structure does not change under a value-only PATCH.
//
// So the read stays and the values are overlaid on top of it. That keeps every
// case the query handles (nesting, TOAST, columns no tuple carries) while
// taking the racing value from the log, where it is pinned to the commit.
//
// # Why absence is read differently per column
//
// cdc.Change.Columns skips both NULL and unchanged-TOAST columns, so a missing
// key is ambiguous in general. It is not ambiguous per column:
//
//   - numeric, boolean, date, time and timestamptz are fixed-size and are never
//     TOASTed, so absence can only mean NULL. Those are overlaid to nil.
//   - text is varlena and can be TOASTed, so absence means "NULL or unchanged".
//     Those keep whatever the read returned, which is right whenever the value
//     was unchanged — the only case the log leaves genuinely undecidable is a
//     large text value set to NULL by this commit and away from NULL by a later
//     one, which the read then reports. That residue is documented rather than
//     guessed at.

// walKey identifies one detail row of one table.
type walKey struct {
	table string
	id    int64
}

// walOverlay holds the detail-row column values one transaction's own WAL
// tuples carry. A nil overlay means "nothing to overlay" and every lookup
// misses, which is what the whole-submodel and backfill paths pass.
type walOverlay map[walKey]map[string][]byte

// overlayTables are the detail tables whose values are taken from the WAL
// rather than from the read-back.
//
// Both are keyed by submodel_element.id and hold one row per element, which is
// what makes the overlay a straight column swap. The multi-row detail tables
// (multilanguage_property_value above all) would need the whole row set of the
// commit to be reconstructed before they could be overlaid the same way, and a
// partial overlay there would be worse than none — so they still re-read, and
// still carry the race. Named here so the boundary is visible rather than
// implied by which cases happen to be handled below.
var overlayTables = map[string]bool{
	"property_element": true,
	"range_element":    true,
}

// toastableColumns are the varlena columns of overlayTables: absence in a tuple
// means NULL *or* unchanged for these, and NULL alone for every other column.
var toastableColumns = map[string]bool{
	"value_text": true,
	"min_text":   true,
	"max_text":   true,
}

// newWalOverlay collects the overlayable detail rows of one transaction.
//
// Deletes are skipped: the row is gone, there is no value to carry, and the
// event for a deleted element carries no value either.
func newWalOverlay(changes []cdc.Change) walOverlay {
	var overlay walOverlay
	for _, c := range changes {
		if !overlayTables[c.Table] || c.Type == cdc.Delete {
			continue
		}
		raw, ok := c.Columns["id"]
		if !ok {
			continue
		}
		id, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			continue
		}
		if overlay == nil {
			overlay = make(walOverlay)
		}
		// Last write of a transaction wins. A transaction that wrote the same
		// row twice ends at the second value, which is what the commit leaves
		// behind and therefore what the event must carry.
		overlay[walKey{table: c.Table, id: id}] = c.Columns
	}
	return overlay
}

// columns returns the WAL tuple for one detail row, or nil if this commit did
// not write it.
func (o walOverlay) columns(table string, id int64) map[string][]byte {
	if o == nil {
		return nil
	}
	return o[walKey{table: table, id: id}]
}

// overlayValue resolves one column against the WAL tuple, falling back to what
// the read returned.
//
// present  → the commit wrote this value; use it.
// absent, not TOASTable → the commit wrote NULL; drop the read's value.
// absent, TOASTable     → NULL or unchanged; keep the read's value.
func overlayValue(cols map[string][]byte, name string, queried *string) *string {
	if cols == nil {
		return queried
	}
	if raw, ok := cols[name]; ok {
		s := string(raw)
		return &s
	}
	if toastableColumns[name] {
		return queried
	}
	return nil
}

// overlayBool is overlayValue for the boolean column, which the reconstruction
// carries as a *bool rather than as text.
func overlayBool(cols map[string][]byte, name string, queried *bool) *bool {
	if cols == nil {
		return queried
	}
	raw, ok := cols[name]
	if !ok {
		// boolean is fixed-size and never TOASTed, so absence is NULL.
		return nil
	}
	// pgoutput renders boolean as "t"/"f".
	v := string(raw) == "t" || string(raw) == "true"
	return &v
}
