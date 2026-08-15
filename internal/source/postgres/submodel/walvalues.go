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
//
// # Why multilanguage_property_value is a replacement, not an overlay
//
// The column swap works because property_element and range_element hold one row
// per element. A MultiLanguageProperty's value is one row per language, so a
// tuple on its own is a fragment, not a value — which is why that table was left
// out of the first fix. It is handled now, but by taking the commit's whole row
// set or nothing at all; see newWalOverlay.

// walKey identifies one detail row of one table.
type walKey struct {
	table string
	id    int64
}

// walOverlay holds the detail-row values one transaction's own WAL tuples
// carry. A nil overlay means "nothing to overlay" and every lookup misses,
// which is what the whole-submodel and backfill paths pass.
//
// Two shapes, because the tables have two shapes: rows for the single-row
// detail tables, where the overlay is a column swap, and mlp for
// multilanguage_property_value, where one element's value is a whole set of
// rows and the swap has to be a replacement.
type walOverlay struct {
	rows map[walKey]map[string][]byte
	mlp  map[int64][]mlpValue
	// mlpUnusable disables the multilanguage overlay for the whole transaction.
	// See newWalOverlay for the one case that sets it.
	mlpUnusable bool
}

// mlpValue is one language entry of a MultiLanguageProperty.
type mlpValue struct {
	language string
	text     string
}

// overlayTables are the single-row detail tables whose values are taken from
// the WAL rather than from the read-back.
//
// Both are keyed by submodel_element.id and hold one row per element, which is
// what makes the overlay a straight column swap. multilanguage_property_value
// is not among them because one element's value is several rows there; it is
// overlaid too, but as a set — see newWalOverlay.
var overlayTables = map[string]bool{
	"property_element": true,
	"range_element":    true,
}

// mlpTable is the multi-row detail table, keyed by submodel_element_id rather
// than by submodel_element.id.
const mlpTable = "multilanguage_property_value"

// toastableColumns are the varlena columns of overlayTables: absence in a tuple
// means NULL *or* unchanged for these, and NULL alone for every other column.
var toastableColumns = map[string]bool{
	"value_text": true,
	"min_text":   true,
	"max_text":   true,
}

// newWalOverlay collects the overlayable detail rows of one transaction.
//
// For the single-row tables, deletes are skipped: the row is gone, there is no
// value to carry, and the event for a deleted element carries no value either.
//
// # Why multilanguage_property_value needs the delete
//
// One element's value is several rows there, so a tuple on its own says
// nothing — the commit may have touched one language out of five, and
// publishing that one as the value would be worse than the read-back it
// replaces. What makes the set knowable is how BaSyx Go writes it:
// MultiLanguagePropertyHandler.UpdateValueOnly deletes *all* of the element's
// rows and inserts the new set, in one transaction. So a delete attributed to
// an element marks a clean slate, and the rows inserted after it are the
// commit's whole value — including the empty set, which is a value reset.
//
// Without such a delete the set cannot be established (element creation, a
// whole-submodel write) and the read-back stands, race and all. Same for a row
// whose tuple does not carry language or text: both are varlena, so absence is
// NULL or unchanged-TOAST, and neither can be reproduced. Completeness before
// use — a partial set is worse than none.
func newWalOverlay(changes []cdc.Change) *walOverlay {
	overlay := &walOverlay{}
	for _, c := range changes {
		switch {
		case c.Table == mlpTable:
			overlay.collectMLP(c)
		case overlayTables[c.Table] && c.Type != cdc.Delete:
			raw, ok := c.Columns["id"]
			if !ok {
				continue
			}
			id, err := strconv.ParseInt(string(raw), 10, 64)
			if err != nil {
				continue
			}
			if overlay.rows == nil {
				overlay.rows = make(map[walKey]map[string][]byte)
			}
			// Last write of a transaction wins. A transaction that wrote the
			// same row twice ends at the second value, which is what the commit
			// leaves behind and therefore what the event must carry.
			overlay.rows[walKey{table: c.Table, id: id}] = c.Columns
		}
	}
	return overlay
}

// collectMLP folds one multilanguage_property_value tuple into the overlay.
func (o *walOverlay) collectMLP(c cdc.Change) {
	id, ok := mlpElementID(c)
	if !ok {
		// A delete tuple that does not name its element is a wipe of unknown
		// ownership — it may have hit an element whose inserts this commit also
		// carries, which would make that element's set look complete when rows
		// were removed behind it. Nothing in the transaction can be trusted
		// then. (Inserts always carry the column, so in practice this is a
		// delete written before REPLICA IDENTITY FULL took effect.)
		if c.Type == cdc.Delete {
			o.mlpUnusable = true
		}
		return
	}
	if o.mlp == nil {
		o.mlp = make(map[int64][]mlpValue)
	}
	if c.Type == cdc.Delete {
		// The wipe. Everything before it is gone; an entry that stays nil until
		// the inserts arrive is the established empty set.
		o.mlp[id] = []mlpValue{}
		return
	}
	rows, wiped := o.mlp[id]
	if !wiped {
		// Inserts before any wipe say nothing about the rows left untouched.
		return
	}
	lang, hasLang := c.Columns["language"]
	text, hasText := c.Columns["text"]
	if !hasLang || !hasText {
		o.mlp[id] = nil
		return
	}
	if rows == nil {
		// A row of this set was already found unusable; one bad row spoils it.
		return
	}
	o.mlp[id] = append(rows, mlpValue{language: string(lang), text: string(text)})
}

// mlpElementID reads the owning element out of a multilanguage_property_value
// tuple. Delete tuples carry it only under REPLICA IDENTITY FULL, which the
// adapter sets on this table at startup.
func mlpElementID(c cdc.Change) (int64, bool) {
	raw, ok := c.Columns["submodel_element_id"]
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}

// columns returns the WAL tuple for one single-row detail row, or nil if this
// commit did not write it.
func (o *walOverlay) columns(table string, id int64) map[string][]byte {
	if o == nil {
		return nil
	}
	return o.rows[walKey{table: table, id: id}]
}

// multiLanguageValues returns the commit's own language set for one element.
// ok is false when the set could not be established, and the caller must then
// read the element back as before.
func (o *walOverlay) multiLanguageValues(elementID int64) ([]mlpValue, bool) {
	if o == nil || o.mlpUnusable {
		return nil, false
	}
	rows, ok := o.mlp[elementID]
	if !ok || rows == nil {
		return nil, false
	}
	return rows, true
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
