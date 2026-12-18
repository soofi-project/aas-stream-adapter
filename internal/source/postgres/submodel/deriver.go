// Package submodel derives submodel and submodel-element events from BaSyx
// Go's normalised schema.
//
// It runs inside the replica engine: Resolve sees the replica as it stood
// before the commit, Derive as it stands after it. Identity — which submodel,
// which root element, which idShort path — comes from the first, content from
// the second, so both are the commit's own and neither is a read-back of the
// primary.
package submodel

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5"

	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/smdiff"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// SourceName labels this stream's spans and logs.
const SourceName = "postgresql-submodel-repo"

// smeIDColumn maps each SubmodelElement-family table to the column holding
// the submodel_element.id it belongs to. A change on any of them is a change
// of that element (reported at that element or the ancestor it collapses
// into, see resolveTouchedElements).
var smeIDColumn = map[string]string{
	"submodel_element":                           "id",
	"property_element":                           "id",
	"range_element":                              "id",
	"file_element":                               "id",
	"blob_element":                               "id",
	"reference_element":                          "id",
	"relationship_element":                       "id",
	"annotated_relationship_element":             "id",
	"entity_element":                             "id",
	"operation_element":                          "id",
	"basic_event_element":                        "id",
	"submodel_element_list":                      "id",
	"submodel_element_semantic_id_reference":     "id",
	"multilanguage_property_value":               "submodel_element_id",
	"multilanguage_property_payload":             "submodel_element_id",
	"property_element_payload":                   "property_element_id",
	"submodel_element_payload":                   "submodel_element_id",
	"submodel_element_semantic_id_reference_key": "reference_id",
}

// ReplicaIdentityFullTables need REPLICA IDENTITY FULL on the primary, so a
// delete tuple names its owner by itself, and an update of an element row
// carries its old tuple (renames, position shifts). resolveTouchedElements
// uses the tuple first and falls back to the replica's pre-apply rows for an
// element the commit's tuples do not place.
var ReplicaIdentityFullTables = []string{"submodel", "submodel_element", "multilanguage_property_value"}

// Deriver derives one stream's events.
//
// With WholeEntity unset it is the submodel stream: element-only commits
// produce one SmeCreated / SmeUpdated / SmeDeleted per changed element, at
// smdiff's granularity (resolveTouchedElements),
// commits on the submodel row one SmCreated / SmUpdated / SmDeleted per
// submodel. With WholeEntity set it is the bridge's maintainer stream: one
// SmUpdated with the whole submodel per submodel an element-only commit
// touched.
type Deriver struct {
	WholeEntity bool
	// AttachPostImage sets the whole submodel as the commit left it on every
	// element event of the submodel stream, deletes included. The bridge sets
	// it for EVENT_PERSPECTIVE=observable only: that perspective extracts the
	// observed container from it, so its payload is the state of exactly this
	// commit. It makes the stream's outbox rows larger; element payloads never
	// read it, so the change perspective's output is the same either way. The
	// reconstruction is shared with the maintainer stream through the
	// commit's replica.CommitMemo. Ignored with WholeEntity set.
	AttachPostImage bool
	// AttachPriorImage sets the whole submodel as it was before the commit
	// on the SmUpdated of a commit on the submodel row (BaSyx Go 1.1.5 writes
	// it when a PUT changes the submodel itself; a PUT that changes elements
	// alone arrives as element events). The bridge sets it:
	// its SME expansion diffs the update against the prior state, so even
	// the first such update after a start breaks down into element events
	// plus the submodel-level update, as MongoDB's pre-image diff does,
	// instead of a submodel-level update alone. It also sets the state
	// before the commit on the SmDeleted of a deleted submodel (Submodel
	// stays id-only), so the bridge routes the delete from the
	// BasicEventElements it declared. It costs one more
	// reconstruction per such commit, deletes included, read from the
	// replica before the apply, and an outbox row that carries the whole
	// prior submodel. Leave it unset with SOURCE_CONTENT_READ=live: that mode
	// reads the primary, where the commit is already visible, so the
	// "prior" state would be the post state. Ignored with WholeEntity set.
	AttachPriorImage bool
	// ReadsLive is set with SOURCE_CONTENT_READ=live. Resolve then reads the
	// primary as it is now, not the replica before the commit, so an
	// element's submodel can be gone because a later commit deleted it. Only
	// in that mode is a missing submodel skipped; on the replica it means
	// divergence.
	ReadsLive bool
	log       *slog.Logger
	// reader is a test seam; production reads through dbReader.
	reader func(q pgq.Querier) stateReader
}

// NewDeriver returns a Deriver.
func NewDeriver(wholeEntity bool, log *slog.Logger) *Deriver {
	if log == nil {
		log = slog.Default()
	}
	api, err := readapi.New()
	if err != nil {
		// readapi.New fails only on a constant verification mode it parses.
		panic(fmt.Sprintf("postgres/submodel: embedded BaSyx read path: %v", err))
	}
	return &Deriver{WholeEntity: wholeEntity, log: log, reader: func(q pgq.Querier) stateReader {
		return dbReader{q: q, api: api}
	}}
}

var _ replica.Deriver = (*Deriver)(nil)

// stateReader is everything derivation asks of one state of the replica.
// found is false when the row does not exist in that state.
type stateReader interface {
	// elementNodes returns the rows of each of ids that exists and of all of
	// their ancestors, in one query. A node's smID is "" when the element
	// row exists but its submodel row does not, which on the replica means
	// divergence (Deriver.missingSubmodel).
	elementNodes(ctx context.Context, ids []string) (map[string]elementNode, error)
	submodelIdentifier(ctx context.Context, surrogate string) (string, bool, error)
	// readElement reads the element smeID with its subtree.
	readElement(ctx context.Context, smeID string) (aastypes.ISubmodelElement, error)
	readSubmodel(ctx context.Context, smID string) (aastypes.ISubmodel, error)
	// modelType is the submodel_element row's model_type (the SDK's
	// ModelType), found false without the row.
	modelType(ctx context.Context, smeID string) (aastypes.ModelType, bool, error)
	// submodelSurrogates maps each of smeIDs that exists to its
	// submodel_element.submodel_id, in one query.
	submodelSurrogates(ctx context.Context, smeIDs []string) (map[string]string, error)
}

// dbReader reads one state through q. Content — a submodel, an element with
// its subtree — is read by BaSyx Go's own read path (pkg/readapi), so an
// event carries what BaSyx' REST API would answer for the same state. That
// path takes a *sql.Tx; q must therefore be a pgq.SQLTx.
type dbReader struct {
	q   pgq.Querier
	api *readapi.Reader
}

func (r dbReader) tx() (*sql.Tx, error) {
	s, ok := r.q.(pgq.SQLTx)
	if !ok {
		return nil, fmt.Errorf("postgres/submodel: content is read through a database/sql transaction, got %T", r.q)
	}
	return s.SQL(), nil
}

func (r dbReader) elementNodes(ctx context.Context, ids []string) (map[string]elementNode, error) {
	nums := make([]int64, len(ids))
	for i, s := range ids {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse submodel_element id %q: %w", s, err)
		}
		nums[i] = n
	}
	// The submodel is left-joined, so an element row without its submodel
	// row is told apart from a missing element; submodel_identifier is NOT
	// NULL, so "" means no submodel row.
	rows, err := r.q.Query(ctx, `
		WITH RECURSIVE chain(id) AS (
			SELECT id FROM submodel_element WHERE id = ANY($1)
			UNION
			SELECT e.parent_sme_id FROM submodel_element e JOIN chain c ON e.id = c.id
			WHERE e.parent_sme_id IS NOT NULL)
		SELECT e.id::text, COALESCE(e.parent_sme_id::text, ''), e.model_type,
			COALESCE(e.idshort_path, ''), COALESCE(s.submodel_identifier, '')
		FROM chain c
		JOIN submodel_element e ON e.id = c.id
		LEFT JOIN submodel s ON s.id = e.submodel_id`, nums)
	if err != nil {
		return nil, fmt.Errorf("read %d elements with their ancestors: %w", len(ids), err)
	}
	defer rows.Close()
	out := make(map[string]elementNode, len(ids))
	for rows.Next() {
		var id string
		var mt int
		var n elementNode
		if err := rows.Scan(&id, &n.parent, &mt, &n.path, &n.smID); err != nil {
			return nil, fmt.Errorf("read elements with their ancestors: %w", err)
		}
		n.modelType = aastypes.ModelType(mt)
		out[id] = n
	}
	return out, rows.Err()
}

func (r dbReader) submodelIdentifier(ctx context.Context, surrogate string) (string, bool, error) {
	id, err := querySubmodelIdentifier(ctx, r.q, surrogate)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return id, err == nil, err
}

func (r dbReader) modelType(ctx context.Context, smeID string) (aastypes.ModelType, bool, error) {
	id, err := strconv.ParseInt(smeID, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf("parse submodel_element id %q: %w", smeID, err)
	}
	var mt int
	err = r.q.QueryRow(ctx, `SELECT model_type FROM submodel_element WHERE id = $1`, id).Scan(&mt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return aastypes.ModelType(mt), true, nil
}

func (r dbReader) submodelSurrogates(ctx context.Context, smeIDs []string) (map[string]string, error) {
	ids := make([]int64, len(smeIDs))
	for i, s := range smeIDs {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse submodel_element id %q: %w", s, err)
		}
		ids[i] = id
	}
	rows, err := r.q.Query(ctx, `SELECT id::text, submodel_id::text FROM submodel_element WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, fmt.Errorf("read owning submodels of %d elements: %w", len(ids), err)
	}
	defer rows.Close()
	out := make(map[string]string, len(ids))
	for rows.Next() {
		var id, sm string
		if err := rows.Scan(&id, &sm); err != nil {
			return nil, fmt.Errorf("read owning submodels: %w", err)
		}
		out[id] = sm
	}
	return out, rows.Err()
}

// readElement reads the element smeID with its subtree. BaSyx' read path
// addresses an element by its submodel and idShort path, so both are looked
// up first, in the same state.
func (r dbReader) readElement(ctx context.Context, smeID string) (aastypes.ISubmodelElement, error) {
	tx, err := r.tx()
	if err != nil {
		return nil, err
	}
	var smID, path string
	if err := r.q.QueryRow(ctx, `SELECT s.submodel_identifier, e.idshort_path
		FROM submodel_element e JOIN submodel s ON s.id = e.submodel_id
		WHERE e.id = $1`, smeID).Scan(&smID, &path); err != nil {
		return nil, fmt.Errorf("locate element %s: %w", smeID, err)
	}
	return r.api.ReadElement(ctx, tx, smID, path)
}

func (r dbReader) readSubmodel(ctx context.Context, smID string) (aastypes.ISubmodel, error) {
	tx, err := r.tx()
	if err != nil {
		return nil, err
	}
	return r.api.ReadSubmodel(ctx, tx, smID)
}

// postSubmodelKey keys a submodel's post-commit reconstruction in the
// commit's replica.CommitMemo.
type postSubmodelKey string

// readPostSubmodel reads the submodel smID as the commit left it, once per
// commit across all streams: the maintainer stream and the submodel stream
// (AttachPostImage) both need it. Only Derive calls it, on the state after
// the apply, which is the only state the engine's memo exists for.
func readPostSubmodel(ctx context.Context, post stateReader, smID string) (aastypes.ISubmodel, error) {
	memo := replica.CommitMemoFrom(ctx)
	if v, ok := memo.Load(postSubmodelKey(smID)); ok {
		return v.(aastypes.ISubmodel), nil
	}
	sm, err := post.readSubmodel(ctx, smID)
	if err != nil {
		return nil, err
	}
	memo.Store(postSubmodelKey(smID), sm)
	return sm, nil
}

// ensureCommitMemo returns ctx with a commit memo: the engine's, or one for
// this Derive call alone, so a submodel touched by several roots of one
// commit is still reconstructed once.
func ensureCommitMemo(ctx context.Context) context.Context {
	if replica.CommitMemoFrom(ctx) != nil {
		return ctx
	}
	return replica.WithCommitMemo(ctx)
}

// Resolve implements replica.Deriver: identity and classification against the
// replica before the commit.
func (d *Deriver) Resolve(ctx context.Context, q pgq.Querier, tg cdc.TxGroup) (replica.Derivation, error) {
	pre := d.reader(q)
	if !tg.Tables["submodel"] {
		return d.resolveElements(ctx, pre, tg, nil)
	}
	// A commit on a submodel row is a submodel-level event in both modes;
	// the element rows of that submodel are part of the whole submodel it
	// carries. Element rows of any other submodel in the same commit (one
	// whose own row is unchanged) are element changes of their own and go
	// the element path, or they would produce no event at all.
	roots, err := classifySubmodels(ctx, pre, tg.Changes)
	if err != nil {
		return nil, err
	}
	priors, err := d.priorSubmodels(ctx, pre, roots)
	if err != nil {
		return nil, err
	}
	sd := &submodelDerivation{d: d, roots: roots, priors: priors, ts: tg.CommitTime}
	foreign, err := foreignElementChanges(ctx, pre, tg.Changes, writtenSubmodels(tg.Changes))
	if err != nil {
		return nil, err
	}
	if len(foreign) == 0 {
		return sd, nil
	}
	skip := make(map[string]bool, len(roots))
	for _, r := range roots {
		skip[r.ID] = true
	}
	ed, err := d.resolveElements(ctx, pre, subGroup(tg, foreign), skip)
	if err != nil {
		return nil, err
	}
	return &mixedDerivation{submodels: sd, elements: ed}, nil
}

// resolveElements resolves an element-only commit, or the element part of a
// mixed one. skip names submodels, by identifier, whose events the commit's
// submodel-level part already carries.
func (d *Deriver) resolveElements(ctx context.Context, pre stateReader, tg cdc.TxGroup, skip map[string]bool) (*elementDerivation, error) {
	elems, deferred, rows, err := d.resolveTouchedElements(ctx, pre, tg)
	if err != nil {
		return nil, err
	}
	marked, err := changesBasicEventElement(ctx, pre, tg.Changes)
	if err != nil {
		return nil, err
	}
	return &elementDerivation{d: d, elems: elems, deferred: deferred, rows: rows, tg: tg, marked: marked, skip: skip}, nil
}

// writtenSubmodels returns the surrogates of the submodel rows a commit
// writes, from new and old tuples alike.
func writtenSubmodels(changes []cdc.Change) map[string]bool {
	out := make(map[string]bool)
	for _, c := range changes {
		if c.Table != "submodel" {
			continue
		}
		for _, cols := range []map[string][]byte{c.Columns, c.OldColumns} {
			if id := string(cols["id"]); id != "" {
				out[id] = true
			}
		}
	}
	return out
}

// foreignElementChanges returns the commit's element-table changes that do
// not belong to a submodel in own (by surrogate). The owner comes from the
// commit's own submodel_element tuples first and from the replica before
// the commit otherwise, in one query for all of them. A change whose element
// is in neither is returned too: its owner is known only after the apply,
// and the element part drops it there if it belongs to a submodel in own.
func foreignElementChanges(ctx context.Context, pre stateReader, changes []cdc.Change, own map[string]bool) ([]cdc.Change, error) {
	owner := make(map[string]string)
	for _, c := range changes {
		if c.Table != "submodel_element" {
			continue
		}
		if id, sm := string(c.Columns["id"]), string(c.Columns["submodel_id"]); id != "" && sm != "" {
			owner[id] = sm
		}
	}
	var unknown []string
	asked := make(map[string]bool)
	for _, c := range changes {
		col, ok := smeIDColumn[c.Table]
		if !ok {
			continue
		}
		id := string(c.Columns[col])
		if _, known := owner[id]; id == "" || known || asked[id] {
			continue
		}
		asked[id] = true
		unknown = append(unknown, id)
	}
	if len(unknown) > 0 {
		found, err := pre.submodelSurrogates(ctx, unknown)
		if err != nil {
			return nil, err
		}
		for id, sm := range found {
			owner[id] = sm
		}
	}
	var foreign []cdc.Change
	for _, c := range changes {
		col, ok := smeIDColumn[c.Table]
		if !ok {
			continue
		}
		id := string(c.Columns[col])
		if id == "" {
			continue
		}
		if sm, known := owner[id]; known && own[sm] {
			continue
		}
		foreign = append(foreign, c)
	}
	return foreign, nil
}

// subGroup returns tg with only changes, and Tables to match.
func subGroup(tg cdc.TxGroup, changes []cdc.Change) cdc.TxGroup {
	out := tg
	out.Changes = changes
	out.Tables = make(map[string]bool)
	for _, c := range changes {
		out.Tables[c.Table] = true
	}
	return out
}

// mixedDerivation is a commit that writes the row of one submodel and only
// element rows of another. Its events are the submodel-level ones first, then
// the element events, each part in its own order.
type mixedDerivation struct {
	submodels *submodelDerivation
	elements  *elementDerivation
}

// Derive implements replica.Derivation.
func (m *mixedDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	ctx = ensureCommitMemo(ctx)
	evs, err := m.submodels.Derive(ctx, q)
	if err != nil {
		return nil, err
	}
	more, err := m.elements.Derive(ctx, q)
	if err != nil {
		return nil, err
	}
	return append(evs, more...), nil
}

// ChangesRegistrations implements replica.RegistrationChanger. The engine
// stamps one answer on every outbox row of the commit, and the element part
// decides. A registration change in the submodel part is covered by order:
// the route gate holds SmCreated and SmUpdated until the commit is applied,
// and Derive emits them before the element events. SmDeleted is not held, so
// a BasicEventElement deleted with its submodel can still match an unmarked
// element event of the same commit, which needs a cross-submodel observed.
func (m *mixedDerivation) ChangesRegistrations() bool { return m.elements.marked }

// classifySubmodels classifies the commit's submodel rows by business
// identifier (BaSyx Go implements a PUT as delete plus insert of the same
// identifier). A delete tuple that lacks the identifier is resolved from an
// earlier change of the same surrogate in this commit, and otherwise from the
// replica's pre-apply row, which still exists.
func classifySubmodels(ctx context.Context, pre stateReader, changes []cdc.Change) ([]cdc.RootChange, error) {
	seen := make(map[string]string)
	for _, c := range changes {
		if c.Table == "submodel" {
			if id := string(c.Columns["submodel_identifier"]); id != "" {
				seen[string(c.Columns["id"])] = id
			}
		}
	}
	var firstErr error
	roots := cdc.ClassifyRootChanges(changes, "submodel", func(c cdc.Change) string {
		if id := string(c.Columns["submodel_identifier"]); id != "" {
			return id
		}
		surrogate := string(c.Columns["id"])
		if id, ok := seen[surrogate]; ok {
			return id
		}
		id, found, err := pre.submodelIdentifier(ctx, surrogate)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if found {
			seen[surrogate] = id
		}
		return id
	})
	return roots, firstErr
}

// priorSubmodels reads, with AttachPriorImage set, the state before the
// commit of every submodel the commit updates or deletes, keyed by
// identifier. The bridge diffs an update against it and routes a delete from
// it. pre is
// the replica before the apply. It reads past the commit memo on purpose:
// the memo holds post-commit states only (readPostSubmodel), and the engine
// installs it after the apply, so a prior state can never be mistaken for a
// post state there. The prior state only enriches the event, so a submodel
// it cannot be read for (missing in the replica before the commit, or not
// reconstructable) gets none and the commit goes on: the bridge then diffs
// against its own snapshot. A broken connection still fails the commit, at
// the apply that follows on the same transaction.
func (d *Deriver) priorSubmodels(ctx context.Context, pre stateReader, roots []cdc.RootChange) (map[string]aastypes.ISubmodel, error) {
	if !d.AttachPriorImage || d.WholeEntity {
		return nil, nil
	}
	var priors map[string]aastypes.ISubmodel
	for _, r := range roots {
		if (r.Outcome != cdc.RootUpdated && r.Outcome != cdc.RootDeleted) || r.ID == "" {
			continue
		}
		sm, err := pre.readSubmodel(ctx, r.ID)
		if err != nil {
			reason := "unreadable"
			if errors.Is(err, readapi.ErrNotFound) || errors.Is(err, pgx.ErrNoRows) {
				reason = "missing in the replica"
			}
			msg := "postgres: submodel update without a prior state; the bridge diffs it against its own snapshot"
			if r.Outcome == cdc.RootDeleted {
				msg = "postgres: submodel delete without a prior state; the bridge routes it against its registration index"
			}
			d.log.WarnContext(ctx, msg, "submodel_id", r.ID, "reason", reason, "error", err)
			continue
		}
		if priors == nil {
			priors = make(map[string]aastypes.ISubmodel)
		}
		priors[r.ID] = sm
	}
	return priors, nil
}

type submodelDerivation struct {
	d     *Deriver
	roots []cdc.RootChange
	// priors holds the pre-commit state of updated and deleted submodels by
	// identifier (Deriver.AttachPriorImage).
	priors map[string]aastypes.ISubmodel
	ts     time.Time
}

// Derive implements replica.Derivation.
func (s *submodelDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	post := s.d.reader(q)
	var events []event.Event
	for _, r := range s.roots {
		switch r.Outcome {
		case cdc.RootDeleted:
			if r.ID == "" {
				// The identifier comes from the delete tuple, an earlier change
				// in this commit, or the replica's pre-commit row. If none has
				// it, the replica has diverged from the primary, and an event
				// with an empty id would hide that, so halt instead.
				return nil, fmt.Errorf("submodel delete with surrogate %q resolves to no identifier: the replica has diverged from the primary (or, with SOURCE_CONTENT_READ=live, the primary lacks the row); re-seed it by deleting the adapter_replica_state row in the replica and restarting with SOURCE_REPLICA_RESEED=1",
					string(r.Last.Columns["id"]))
			}
			// Submodel stays id-only, so the wire payload of a delete is
			// unchanged. PriorSubmodel never reaches the wire.
			events = append(events, &event.SubmodelEvent{Type: event.SmDeleted, Submodel: aastypes.NewSubmodel(r.ID), PriorSubmodel: s.priors[r.ID], Timestamp: s.ts})
		case cdc.RootCreated, cdc.RootUpdated:
			typ := event.SmCreated
			if r.Outcome == cdc.RootUpdated {
				typ = event.SmUpdated
			}
			sm, err := readPostSubmodel(ctx, post, r.ID)
			if err != nil {
				return nil, fmt.Errorf("read submodel %q after the commit: %w", r.ID, err)
			}
			ev := &event.SubmodelEvent{Type: typ, Submodel: sm, Timestamp: s.ts}
			if typ == event.SmUpdated {
				ev.PriorSubmodel = s.priors[r.ID]
			}
			events = append(events, ev)
		}
	}
	return events, nil
}

// resolvedElement is one element a commit reports a change of: the element
// that changed, or the ancestor it collapses into (resolveTouchedElements).
// Identity comes from the element's own WAL tuple when the commit wrote its
// row, otherwise from the replica before the commit.
type resolvedElement struct {
	id          string
	smID        string
	typ         cdc.ChangeType
	idShortPath string
	keyType     string
	// ancestorTypes are the key types of the element's ancestors, outermost
	// first (event.SubmodelEvent.AncestorKeyTypes).
	ancestorTypes []string
}

// elementNode is one submodel_element row as derivation needs it.
type elementNode struct {
	// parent is parent_sme_id, "" for a top-level element.
	parent    string
	modelType aastypes.ModelType
	path      string
	// smID is the submodel's identifier; "" when the submodel row is
	// missing. Nodes taken from the commit's tuples carry surrogate instead.
	smID      string
	surrogate string
}

// smeRow is what the commit's own submodel_element tuples say about one
// element.
type smeRow struct {
	inserted, deleted, renamed bool
	// ownChange is set for an insert, a delete, and an update that changes
	// the row's content beyond its position and its idshort_path: a prepend
	// moves the siblings' positions, and a rename rewrites the path of every
	// descendant, and neither is a change of those elements.
	ownChange bool
	node      elementNode
	hasNode   bool
	// oldPath is the element's path before the commit, for a delete and a
	// rename.
	oldPath string
}

// smeRowsOf collects the commit's submodel_element tuples per element.
func smeRowsOf(changes []cdc.Change) map[string]*smeRow {
	rows := make(map[string]*smeRow)
	for _, c := range changes {
		if c.Table != "submodel_element" {
			continue
		}
		id := string(c.Columns["id"])
		if id == "" {
			continue
		}
		r := rows[id]
		if r == nil {
			r = &smeRow{}
			rows[id] = r
		}
		switch c.Type {
		case cdc.Insert:
			r.inserted, r.ownChange = true, true
		case cdc.Delete:
			r.deleted, r.ownChange = true, true
			if r.oldPath == "" {
				r.oldPath = string(c.Columns["idshort_path"])
			}
		case cdc.Update:
			switch {
			case c.Unchanged:
			case c.OldColumns == nil:
				// No old tuple to compare with: count it as a change.
				r.ownChange = true
			default:
				if string(c.OldColumns["id_short"]) != string(c.Columns["id_short"]) {
					r.renamed = true
					if r.oldPath == "" {
						r.oldPath = string(c.OldColumns["idshort_path"])
					}
				}
				if rowContentChanged(c) {
					r.ownChange = true
				}
			}
		}
		if c.Type != cdc.Delete || !r.hasNode {
			if surrogate := string(c.Columns["submodel_id"]); surrogate != "" {
				r.node = elementNode{
					parent:    parentOfSMETuple(id, c.Columns),
					modelType: modelTypeOfSMETuple(c.Columns["model_type"]),
					path:      string(c.Columns["idshort_path"]),
					surrogate: surrogate,
				}
				r.hasNode = true
			}
		}
	}
	return rows
}

// positionalColumns of submodel_element change without the element itself
// changing: its position among its siblings, and its path when an ancestor
// is renamed. db_* columns are bookkeeping.
var positionalColumns = map[string]bool{"position": true, "idshort_path": true}

// rowContentChanged reports whether a submodel_element update with an old
// tuple changes anything but positional and bookkeeping columns.
func rowContentChanged(c cdc.Change) bool {
	cols := make(map[string]bool, len(c.States))
	for k := range c.Columns {
		cols[k] = true
	}
	for k := range c.OldColumns {
		cols[k] = true
	}
	for k := range c.States {
		cols[k] = true
	}
	for k := range cols {
		if positionalColumns[k] || strings.HasPrefix(k, "db_") || c.States[k] == cdc.ColumnUnchanged {
			continue
		}
		oldV, oldOK := c.OldColumns[k]
		newV, newOK := c.Columns[k]
		if oldOK != newOK || string(oldV) != string(newV) {
			return true
		}
	}
	return false
}

// parentOfSMETuple returns a submodel_element tuple's parent element:
// parent_sme_id, else root_sme_id when it names another element (a tuple
// without parent_sme_id), else "" for a top-level element.
func parentOfSMETuple(id string, cols map[string][]byte) string {
	if p := string(cols["parent_sme_id"]); p != "" {
		return p
	}
	if root := string(cols["root_sme_id"]); root != "" && root != id {
		return root
	}
	return ""
}

// modelTypeOfSMETuple parses a submodel_element tuple's model_type column.
// An unreadable one yields a model type the SDK does not know: it never
// descends, so the element counts as atomic, and its key type is the
// abstract SubmodelElement.
func modelTypeOfSMETuple(raw []byte) aastypes.ModelType {
	n, err := strconv.Atoi(string(raw))
	if err != nil {
		return aastypes.ModelType(-1)
	}
	return aastypes.ModelType(n)
}

// emptyPayloadInserts returns the elements whose submodel_element_payload
// row this commit inserts (and possibly updates) with every payload list
// empty. BaSyx Go leaves the row out while all lists are empty and writes it
// on a later container PUT, so such a write turns "no row" into "a row that
// says nothing": no change of the element.
func emptyPayloadInserts(changes []cdc.Change) map[string]bool {
	first := map[string]cdc.ChangeType{}
	last := map[string]map[string][]byte{}
	for _, c := range changes {
		if c.Table != "submodel_element_payload" {
			continue
		}
		id := string(c.Columns["submodel_element_id"])
		if id == "" {
			continue
		}
		if _, ok := first[id]; !ok {
			first[id] = c.Type
		}
		last[id] = c.Columns
	}
	out := map[string]bool{}
	for id, t := range first {
		if t == cdc.Insert && payloadListsEmpty(last[id]) {
			out[id] = true
		}
	}
	return out
}

// payloadListsEmpty reports whether every *_payload column of a tuple is
// NULL, JSON null, [] or {}.
func payloadListsEmpty(cols map[string][]byte) bool {
	for k, v := range cols {
		if !strings.HasSuffix(k, "_payload") {
			continue
		}
		switch strings.TrimSpace(string(v)) {
		case "", "null", "[]", "{}":
		default:
			return false
		}
	}
	return true
}

// resolveTouchedElements maps the commit's element-table changes to the
// elements they are reported at, deduplicated, in the MongoDB pre-image
// diff's order (smdiff): per submodel, deletes, then creates, then updates,
// each sorted by path.
//
// Each changed row belongs to an element, and is reported at the topmost
// element on its ancestor-or-self chain that is
//   - inserted, deleted or renamed in this commit (its children are part of
//     that change), or
//   - atomic (a list, an annotated relationship, ...: smdiff.DescendsModelType),
//     since changes inside it are changes of it,
//
// and at the element itself otherwise. A renamed element is reported as
// deleted at its old path and created at its new one, as MongoDB's diff
// sees a rename. Rows whose content does not change are not reported: an
// update the replica engine marked unchanged, a sibling's position shift, a
// descendant's path rewritten by a rename, and an empty payload row written
// where none was.
//
// Element rows come from the commit's own submodel_element tuples first (the
// log about its own transaction), then, with their ancestors, from the
// replica before the commit in one query: that state still has a deleted
// element's row, and a value-only update's element with its path. A change
// whose element exists in neither — a row this commit created without
// writing its submodel_element tuple, which BaSyx Go does not do — is
// deferred to Derive and resolved against the state after the commit.
func (d *Deriver) resolveTouchedElements(ctx context.Context, pre stateReader, tg cdc.TxGroup) ([]resolvedElement, []cdc.Change, map[string]*smeRow, error) {
	rows := smeRowsOf(tg.Changes)
	emptyPayload := emptyPayloadInserts(tg.Changes)

	// The changed elements, in first-seen order, with one change each to
	// defer by.
	var candidates []string
	changeOf := map[string]cdc.Change{}
	for _, c := range tg.Changes {
		col, monitored := smeIDColumn[c.Table]
		if !monitored || c.Unchanged {
			continue
		}
		id := string(c.Columns[col])
		if id == "" {
			d.log.Debug("postgres/submodel: element change with empty owner id, skipping",
				"table", c.Table, "type", c.Type)
			continue
		}
		if c.Table == "submodel_element" && !rows[id].ownChange {
			continue
		}
		if c.Table == "submodel_element_payload" && emptyPayload[id] {
			continue
		}
		if _, seen := changeOf[id]; seen {
			continue
		}
		changeOf[id] = c
		candidates = append(candidates, id)
	}
	if len(candidates) == 0 {
		return nil, nil, rows, nil
	}

	nodes, err := nodesFor(ctx, pre, candidates, rows)
	if err != nil {
		return nil, nil, nil, err
	}
	identCache := make(map[string]string)
	var resolved []resolvedElement
	var deferred []cdc.Change
	seen := make(map[string]bool)
	for _, id := range candidates {
		if _, ok := nodes[id]; !ok {
			deferred = append(deferred, changeOf[id])
			continue
		}
		res, err := d.report(ctx, pre, id, nodes, rows, identCache, seen)
		if err != nil {
			return nil, nil, nil, err
		}
		resolved = append(resolved, res...)
	}
	sortResolved(resolved)
	return resolved, deferred, rows, nil
}

// nodesFor returns the element rows of ids and of all their ancestors: from
// the commit's tuples, and for the rest from st in one query.
func nodesFor(ctx context.Context, st stateReader, ids []string, rows map[string]*smeRow) (map[string]elementNode, error) {
	nodes := make(map[string]elementNode)
	for id, r := range rows {
		if r.hasNode {
			nodes[id] = r.node
		}
	}
	var ask []string
	asked := map[string]bool{}
	want := func(id string) {
		if id == "" || asked[id] {
			return
		}
		if _, ok := nodes[id]; ok {
			return
		}
		asked[id] = true
		ask = append(ask, id)
	}
	for _, id := range ids {
		want(id)
	}
	// Parents of tuple rows the commit did not write themselves.
	for _, id := range ids {
		for n, ok := nodes[id]; ok && n.parent != ""; n, ok = nodes[n.parent] {
			want(n.parent)
		}
	}
	if len(ask) == 0 {
		return nodes, nil
	}
	found, err := st.elementNodes(ctx, ask)
	if err != nil {
		return nil, err
	}
	for id, n := range found {
		if _, ok := nodes[id]; !ok {
			nodes[id] = n
		}
	}
	return nodes, nil
}

// maxElementDepth bounds an ancestor walk, so a corrupt parent cycle cannot
// hang derivation.
const maxElementDepth = 1024

// chainOf returns id and its ancestors as far as nodes holds them, the
// element first.
func chainOf(id string, nodes map[string]elementNode) []string {
	chain := []string{id}
	for n, ok := nodes[id]; ok && n.parent != "" && len(chain) < maxElementDepth; n, ok = nodes[n.parent] {
		chain = append(chain, n.parent)
	}
	return chain
}

// reportingIndex returns the index in chain (element first) of the element
// the change of chain[0] is reported at: the topmost one inserted, deleted
// or renamed in this commit, or atomic, else chain[0].
func reportingIndex(chain []string, nodes map[string]elementNode, rows map[string]*smeRow) int {
	for i := len(chain) - 1; i > 0; i-- {
		if r := rows[chain[i]]; r != nil && (r.inserted || r.deleted || r.renamed) {
			return i
		}
		if n, ok := nodes[chain[i]]; ok && !smdiff.DescendsModelType(n.modelType) {
			return i
		}
	}
	return 0
}

// report resolves the element id is reported at into its events, nil when
// that element was reported already, is foreign to the read state, or both
// appears and disappears within the commit.
func (d *Deriver) report(ctx context.Context, st stateReader, id string, nodes map[string]elementNode, rows map[string]*smeRow, identCache map[string]string, seen map[string]bool) ([]resolvedElement, error) {
	chain := chainOf(id, nodes)
	i := reportingIndex(chain, nodes, rows)
	rep := chain[i]
	if seen[rep] {
		return nil, nil
	}
	seen[rep] = true
	n := nodes[rep]
	smID := n.smID
	if n.surrogate != "" {
		ident, found, err := cachedIdentifier(ctx, st, n.surrogate, identCache)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, d.missingSubmodel(ctx, rep, "submodel surrogate "+n.surrogate)
		}
		smID = ident
	}
	if smID == "" {
		return nil, d.missingSubmodel(ctx, rep, "its submodel")
	}
	var ancestors []string
	for j := len(chain) - 1; j > i; j-- {
		ancestors = append(ancestors, aasref.ModelTypeKeyType(nodes[chain[j]].modelType))
	}
	base := resolvedElement{id: rep, smID: smID, keyType: aasref.ModelTypeKeyType(n.modelType), ancestorTypes: ancestors}
	r := rows[rep]
	switch {
	case r != nil && r.inserted && r.deleted:
		d.log.Debug("postgres/submodel: element created and deleted within one commit, skipping",
			"sme_id", rep, "submodel_id", smID)
		return nil, nil
	case r != nil && r.deleted:
		del := base
		del.typ, del.idShortPath = cdc.Delete, firstNonEmpty(r.oldPath, n.path)
		return []resolvedElement{del}, nil
	case r != nil && r.inserted:
		ins := base
		ins.typ, ins.idShortPath = cdc.Insert, n.path
		return []resolvedElement{ins}, nil
	case r != nil && r.renamed:
		del, ins := base, base
		del.typ, del.idShortPath = cdc.Delete, r.oldPath
		ins.typ, ins.idShortPath = cdc.Insert, n.path
		return []resolvedElement{del, ins}, nil
	default:
		upd := base
		upd.typ, upd.idShortPath = cdc.Update, n.path
		return []resolvedElement{upd}, nil
	}
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// sortResolved puts resolved elements in the MongoDB pre-image diff's order:
// submodels in first-seen order, within each deletes, then creates, then
// updates, each sorted by path.
func sortResolved(res []resolvedElement) {
	smOrder := map[string]int{}
	for _, r := range res {
		if _, ok := smOrder[r.smID]; !ok {
			smOrder[r.smID] = len(smOrder)
		}
	}
	rank := func(t cdc.ChangeType) int {
		switch t {
		case cdc.Delete:
			return 0
		case cdc.Insert:
			return 1
		default:
			return 2
		}
	}
	sort.SliceStable(res, func(a, b int) bool {
		x, y := res[a], res[b]
		if smOrder[x.smID] != smOrder[y.smID] {
			return smOrder[x.smID] < smOrder[y.smID]
		}
		if rank(x.typ) != rank(y.typ) {
			return rank(x.typ) < rank(y.typ)
		}
		return x.idShortPath < y.idShortPath
	})
}

// missingSubmodel handles an element whose submodel row the read state does
// not have. On the replica that is divergence: both states it reads hold
// whole commits of a primary that enforces its foreign keys, so an element
// row without its submodel row cannot come from the primary. The element
// path never sees a submodel created in its own commit (that commit writes a
// submodel row, and its elements are not foreign), and the strict apply does
// not catch it, because an element row applies with foreign keys off. It
// stops the engine with ErrDiverged. With SOURCE_CONTENT_READ=live the read
// state is the primary as it is now, where a later commit may have deleted
// the submodel; it warns and returns nil, and the caller skips the element.
// owner names the missing submodel for the message.
func (d *Deriver) missingSubmodel(ctx context.Context, smeID, owner string) error {
	if d.ReadsLive {
		d.log.WarnContext(ctx, "postgres/submodel: element's submodel not on the primary any more (SOURCE_CONTENT_READ=live), skipping",
			"sme_id", smeID, "submodel", owner)
		return nil
	}
	return fmt.Errorf("element %s belongs to %s, which the replica does not have; "+
		"re-seed it by deleting the adapter_replica_state row in the replica and restarting with SOURCE_REPLICA_RESEED=1: %w",
		smeID, owner, replica.ErrDiverged)
}

func cachedIdentifier(ctx context.Context, r stateReader, surrogate string, cache map[string]string) (string, bool, error) {
	if id, ok := cache[surrogate]; ok {
		return id, true, nil
	}
	id, found, err := r.submodelIdentifier(ctx, surrogate)
	if err != nil || !found {
		return "", found, err
	}
	cache[surrogate] = id
	return id, true, nil
}

// keyTypeOfSMETuple maps a submodel_element tuple's model_type column (the
// SDK's integer ModelType, as text) to its reference key type.
func keyTypeOfSMETuple(raw []byte) string {
	n, err := strconv.Atoi(string(raw))
	if err != nil {
		return ""
	}
	return aasref.ModelTypeKeyType(aastypes.ModelType(n))
}

type elementDerivation struct {
	d        *Deriver
	elems    []resolvedElement
	deferred []cdc.Change
	// rows are the commit's submodel_element tuples, for the deferred
	// changes' reporting element.
	rows map[string]*smeRow
	tg   cdc.TxGroup
	// marked is the commit's changesBasicEventElement answer.
	marked bool
	// skip names submodels whose events the commit's submodel-level part
	// carries (mixedDerivation); their elements produce no element event.
	skip map[string]bool
}

// ChangesRegistrations implements replica.RegistrationChanger.
func (e *elementDerivation) ChangesRegistrations() bool { return e.marked }

// semanticIDTables hold an element's semanticId, keyed by the element's id.
var semanticIDTables = map[string]bool{
	"submodel_element_semantic_id_reference":     true,
	"submodel_element_semantic_id_reference_key": true,
}

// changesBasicEventElement reports whether a commit adds, removes or changes
// a BasicEventElement, which may change the route index's registrations:
//
//   - it writes a basic_event_element row, which holds every field routing
//     depends on (observed, messageBroker, messageTopic, state, direction);
//   - it writes a submodel_element row of model type BasicEventElement (its
//     idShort; a delete carries the type through REPLICA IDENTITY FULL, also
//     when a whole container goes);
//   - it writes the semanticId of an element that is a BasicEventElement
//     before the commit (the semanticId restricts the change types a
//     registration reports). Only these rows need a read, and only for an
//     element the commit does not write a submodel_element row for;
//   - it writes a submodel_element_list row of a list of BasicEventElements:
//     its semanticIdListElement is the semanticId of every item without one
//     (AASd-115). AASd-108 makes every item of such a list a
//     BasicEventElement, so the row's own typeValueListElement decides,
//     before or after the update, without a read.
//
// A commit that only writes other elements is not marked.
func changesBasicEventElement(ctx context.Context, pre stateReader, changes []cdc.Change) (bool, error) {
	if writesBasicEventElement(changes) {
		return true, nil
	}
	typed := map[string]bool{}
	for _, c := range changes {
		if c.Table == "submodel_element" {
			typed[string(c.Columns["id"])] = true
		}
	}
	checked := map[string]bool{}
	for _, c := range changes {
		if !semanticIDTables[c.Table] {
			continue
		}
		smeID := string(c.Columns[smeIDColumn[c.Table]])
		if smeID == "" || typed[smeID] || checked[smeID] {
			continue
		}
		checked[smeID] = true
		mt, found, err := pre.modelType(ctx, smeID)
		if err != nil {
			return false, fmt.Errorf("read model type of element %s: %w", smeID, err)
		}
		if found && mt == aastypes.ModelTypeBasicEventElement {
			return true, nil
		}
	}
	return false, nil
}

// writesBasicEventElement reports whether changes touch a BasicEventElement.
func writesBasicEventElement(changes []cdc.Change) bool {
	for _, c := range changes {
		switch c.Table {
		case "basic_event_element":
			return true
		case "submodel_element":
			if keyTypeOfSMETuple(c.Columns["model_type"]) == basicEventElementKeyType {
				return true
			}
		case "submodel_element_list":
			if listsBasicEventElements(c.Columns) || listsBasicEventElements(c.OldColumns) {
				return true
			}
		}
	}
	return false
}

// basicEventElementListType is typeValueListElement = BasicEventElement as
// BaSyx Go stores it (the SDK's AASSubmodelElements enum, in text format).
var basicEventElementListType = strconv.Itoa(int(aastypes.AASSubmodelElementsBasicEventElement))

// listsBasicEventElements reports whether a submodel_element_list tuple is a
// list of BasicEventElements. A nil tuple (no old tuple sent) is not.
func listsBasicEventElements(cols map[string][]byte) bool {
	return cols != nil && string(cols["type_value_list_element"]) == basicEventElementListType
}

// Derive implements replica.Derivation.
func (e *elementDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	post := e.d.reader(q)
	ctx = ensureCommitMemo(ctx)
	elems := e.elems
	if len(e.deferred) > 0 {
		more, err := e.resolveDeferred(ctx, post)
		if err != nil {
			return nil, err
		}
		elems = append(append([]resolvedElement(nil), elems...), more...)
		sortResolved(elems)
	}

	if e.d.WholeEntity {
		return e.wholeEntityEvents(ctx, post, elems)
	}
	events := make([]event.Event, 0, len(elems))
	for _, re := range elems {
		ev, err := e.elementEvent(ctx, post, re)
		if err != nil {
			return nil, err
		}
		if e.d.AttachPostImage {
			sm, err := readPostSubmodel(ctx, post, re.smID)
			if err != nil {
				return nil, fmt.Errorf("read submodel %s after element change: %w", re.smID, err)
			}
			ev.Submodel = sm
		}
		events = append(events, ev)
	}
	return events, nil
}

// resolveDeferred resolves the changes whose element neither the commit's
// tuples nor the state before it had, against the state after the commit.
func (e *elementDerivation) resolveDeferred(ctx context.Context, post stateReader) ([]resolvedElement, error) {
	ids := make([]string, 0, len(e.deferred))
	for _, c := range e.deferred {
		ids = append(ids, string(c.Columns[smeIDColumn[c.Table]]))
	}
	nodes, err := nodesFor(ctx, post, ids, e.rows)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(e.elems))
	for _, re := range e.elems {
		seen[re.id] = true
	}
	identCache := make(map[string]string)
	var out []resolvedElement
	for i, id := range ids {
		if _, ok := nodes[id]; !ok {
			// Neither before nor after the commit: a row created and
			// deleted within it, or a detail row without its element.
			e.d.log.Debug("postgres/submodel: element change resolves in neither state, skipping",
				"table", e.deferred[i].Table, "sme_id", id)
			continue
		}
		res, err := e.d.report(ctx, post, id, nodes, e.rows, identCache, seen)
		if err != nil {
			return nil, err
		}
		for _, re := range res {
			if !e.skip[re.smID] {
				out = append(out, re)
			}
		}
	}
	return out, nil
}

// elementEvent builds the event of one reported element. A delete reads
// nothing: its identity is complete from before the commit. A create or
// update reads that element alone, with its subtree, as the commit left it,
// not the top-level element around it.
func (e *elementDerivation) elementEvent(ctx context.Context, post stateReader, re resolvedElement) (*event.SubmodelEvent, error) {
	ts := e.tg.CommitTime
	if re.typ == cdc.Delete {
		return &event.SubmodelEvent{
			Type: event.SmeDeleted, SubmodelID: re.smID,
			ElementIDShortPath: re.idShortPath, ElementKeyType: re.keyType,
			AncestorKeyTypes: re.ancestorTypes, Timestamp: ts,
		}, nil
	}
	typ := event.SmeUpdated
	if re.typ == cdc.Insert {
		typ = event.SmeCreated
	}
	elem, err := post.readElement(ctx, re.id)
	if err != nil {
		return nil, fmt.Errorf("read element %s after the commit: %w", re.id, err)
	}
	// ElementIDShortPath is load-bearing: the bridge's router reads it as the
	// event's change path, and an empty one turns an element change into a
	// submodel-level event fanned out to every registration. A top-level
	// element's idShort is its path when no tuple or prior row supplied one.
	path := re.idShortPath
	if path == "" && len(re.ancestorTypes) == 0 {
		if s := elem.IDShort(); s != nil {
			path = *s
		}
	}
	if path == "" {
		e.d.log.Warn("postgres/submodel: element event without idShort path, routing will degrade to submodel level",
			"sme_id", re.id, "submodel_id", re.smID, "change_type", re.typ)
	}
	return &event.SubmodelEvent{
		Type: typ, SubmodelID: re.smID, ElementIDShortPath: path, Element: elem,
		AncestorKeyTypes: re.ancestorTypes, Timestamp: ts,
	}, nil
}

// wholeEntityEvents emits one SmUpdated with the whole submodel per distinct
// submodel the commit's elements belong to, in first-seen order. A deleted
// element still leaves its submodel, so SmUpdated with the post-commit tree
// is the right event in every case.
func (e *elementDerivation) wholeEntityEvents(ctx context.Context, post stateReader, elems []resolvedElement) ([]event.Event, error) {
	seen := make(map[string]bool)
	var events []event.Event
	for _, re := range elems {
		if seen[re.smID] {
			continue
		}
		seen[re.smID] = true
		sm, err := readPostSubmodel(ctx, post, re.smID)
		if err != nil {
			return nil, fmt.Errorf("read submodel %s after element change: %w", re.smID, err)
		}
		events = append(events, &event.SubmodelEvent{Type: event.SmUpdated, Submodel: sm, Timestamp: e.tg.CommitTime})
	}
	return events, nil
}
