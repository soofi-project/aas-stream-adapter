// Package aas derives AssetAdministrationShell events from BaSyx Go's
// normalised schema, inside the replica engine: identity from the replica
// before the commit, content from after it.
package aas

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/eclipse-basyx/basyx-go-components/pkg/readapi"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// SourceName labels this stream's spans and logs.
const SourceName = "postgresql-aas-repo"

// ReplicaIdentityFullTables need REPLICA IDENTITY FULL on the primary, as a
// cross-check: their delete tuples name the owner by themselves. Every other
// side table in sideLinks resolves a delete from the replica's row before the
// commit, looked up by the primary key the tuple carries, so it needs no
// FULL.
var ReplicaIdentityFullTables = []string{"aas", "aas_submodel_reference", "aas_submodel_reference_key"}

// Deriver derives the shell stream's events.
type Deriver struct {
	// ReadsLive is set with SOURCE_CONTENT_READ=live. Resolve then reads the
	// primary as it is now, not the replica before the commit, so a side
	// row's shell can be gone because a later commit deleted it. Only in that
	// mode is a missing shell skipped; on the replica it means divergence.
	// A commit that only deletes side rows of a shell resolves in that mode
	// only while the rows' parents are still there; without them it yields
	// no event, as the live read cannot know the rows any more.
	ReadsLive bool
	log       *slog.Logger
	// reader is a test seam; production reads through dbReader.
	reader func(q pgq.Querier) stateReader
}

// NewDeriver returns a Deriver.
func NewDeriver(log *slog.Logger) *Deriver {
	if log == nil {
		log = slog.Default()
	}
	api, err := readapi.New()
	if err != nil {
		// readapi.New fails only on a constant verification mode it parses.
		panic(fmt.Sprintf("postgres/aas: embedded BaSyx read path: %v", err))
	}
	return &Deriver{log: log, reader: newDBReader(api)}
}

var _ replica.Deriver = (*Deriver)(nil)

// stateReader is what derivation asks of one state of the replica. found is
// false when the row does not exist in that state.
type stateReader interface {
	aasIDBySurrogate(ctx context.Context, surrogate string) (string, bool, error)
	// parentOf reads the parent column (sideLinks) of the row of table whose
	// primary key is pk. parent is "" when the column is NULL.
	parentOf(ctx context.Context, table, pk string) (parent string, found bool, err error)
	readShell(ctx context.Context, aasID string) (aastypes.IAssetAdministrationShell, error)
}

// dbReader reads one state through q. The shell itself is read by BaSyx Go's
// own read path (pkg/readapi), which takes a *sql.Tx: q must be a pgq.SQLTx.
type dbReader struct {
	q   pgq.Querier
	api *readapi.Reader
}

func newDBReader(api *readapi.Reader) func(q pgq.Querier) stateReader {
	return func(q pgq.Querier) stateReader { return dbReader{q: q, api: api} }
}

func notFound(id string, err error) (string, bool, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return id, err == nil, err
}

func (r dbReader) aasIDBySurrogate(ctx context.Context, s string) (string, bool, error) {
	return notFound(resolveAasIDFromSurrogate(ctx, r.q, s))
}

func (r dbReader) parentOf(ctx context.Context, table, pk string) (string, bool, error) {
	link, ok := sideLinks[table]
	if !ok {
		return "", false, fmt.Errorf("no side link for table %q", table)
	}
	id, err := strconv.ParseInt(pk, 10, 64)
	if err != nil {
		return "", false, fmt.Errorf("parse %s.%s %q: %w", table, link.pk, pk, err)
	}
	var parent *string
	err = r.q.QueryRow(ctx, fmt.Sprintf(`SELECT %s::text FROM %s WHERE %s = $1`, link.parent, table, link.pk), id).Scan(&parent)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("read %s of %s %d: %w", link.parent, table, id, err)
	}
	if parent == nil {
		return "", true, nil
	}
	return *parent, true, nil
}

func (r dbReader) readShell(ctx context.Context, aasID string) (aastypes.IAssetAdministrationShell, error) {
	s, ok := r.q.(pgq.SQLTx)
	if !ok {
		return nil, fmt.Errorf("postgres/aas: content is read through a database/sql transaction, got %T", r.q)
	}
	return r.api.ReadShell(ctx, s.SQL(), aasID)
}

// Resolve implements replica.Deriver. A commit that writes an aas row yields
// that shell's event, which carries the whole shell, side rows included. Side
// rows of any other shell in the same commit yield an AasUpdated of their
// own, or they would produce no event at all.
func (d *Deriver) Resolve(ctx context.Context, q pgq.Querier, tg cdc.TxGroup) (replica.Derivation, error) {
	pre := d.reader(q)
	sd := &sideDerivation{d: d, ts: tg.CommitTime, seen: map[string]bool{}, walk: newSideWalker(tg.Changes)}
	var shells *shellDerivation
	if tg.Tables["aas"] {
		roots, err := classifyShells(ctx, pre, tg.Changes)
		if err != nil {
			return nil, err
		}
		shells = &shellDerivation{d: d, roots: roots, ts: tg.CommitTime}
		sd.skipSurrogates = rootSurrogates(tg.Changes)
		sd.skipIDs = make(map[string]bool, len(roots))
		for _, r := range roots {
			sd.skipIDs[r.ID] = true
		}
	}
	if err := sd.resolve(ctx, pre, tg.Changes); err != nil {
		return nil, err
	}
	switch {
	case shells == nil:
		return sd, nil
	case sd.empty():
		return shells, nil
	}
	return &mixedDerivation{shells: shells, sides: sd}, nil
}

// classifyShells classifies the commit's aas rows by business identifier
// (a PUT is delete plus insert of the same identifier). A delete tuple
// without the identifier resolves from the replica before the commit.
func classifyShells(ctx context.Context, pre stateReader, changes []cdc.Change) ([]cdc.RootChange, error) {
	var firstErr error
	roots := cdc.ClassifyRootChanges(changes, "aas", func(c cdc.Change) string {
		if id := string(c.Columns["aas_id"]); id != "" {
			return id
		}
		id, _, err := pre.aasIDBySurrogate(ctx, string(c.Columns["id"]))
		if err != nil && firstErr == nil {
			firstErr = err
		}
		return id
	})
	return roots, firstErr
}

// rootSurrogates returns the surrogates of the aas rows a commit writes, from
// new and old tuples alike (aas has REPLICA IDENTITY FULL).
func rootSurrogates(changes []cdc.Change) map[string]bool {
	out := make(map[string]bool)
	for _, c := range changes {
		if c.Table != "aas" {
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

type shellDerivation struct {
	d     *Deriver
	roots []cdc.RootChange
	ts    time.Time
}

func (s *shellDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	post := s.d.reader(q)
	var events []event.Event
	for _, r := range s.roots {
		switch r.Outcome {
		case cdc.RootDeleted:
			if r.ID == "" {
				// REPLICA IDENTITY FULL puts aas_id in the delete tuple, and the
				// replica still holds the pre-commit row, so an unresolvable
				// surrogate means the replica has diverged from the primary. An
				// event with an empty id would hide that, so halt instead.
				return nil, fmt.Errorf("shell delete with surrogate %q resolves to no identifier: the replica has diverged from the primary (or, with SOURCE_CONTENT_READ=live, the primary lacks the row); re-seed it by deleting the adapter_replica_state row in the replica and restarting with SOURCE_REPLICA_RESEED=1",
					string(r.Last.Columns["id"]))
			}
			events = append(events, &event.AasEvent{Type: event.AasDeleted, AAS: newMinimalAAS(r.ID), Timestamp: s.ts})
		case cdc.RootCreated, cdc.RootUpdated:
			typ := event.AasCreated
			if r.Outcome == cdc.RootUpdated {
				typ = event.AasUpdated
			}
			shell, err := post.readShell(ctx, r.ID)
			if err != nil {
				return nil, fmt.Errorf("read shell %q after the commit: %w", r.ID, err)
			}
			events = append(events, &event.AasEvent{Type: typ, AAS: shell, Timestamp: s.ts})
		}
	}
	return events, nil
}

// mixedDerivation is a commit that writes the aas row of one shell and only
// side rows of another. Its events are the shell events first, then the
// side-row updates.
type mixedDerivation struct {
	shells *shellDerivation
	sides  *sideDerivation
}

func (m *mixedDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	events, err := m.shells.Derive(ctx, q)
	if err != nil {
		return nil, err
	}
	more, err := m.sides.Derive(ctx, q)
	if err != nil {
		return nil, err
	}
	return append(events, more...), nil
}

// sideLink says how a row of a side table points toward its shell: its
// column parent holds the primary key of a row of table up, or, with up
// "aas", the shell's surrogate. pk is the table's primary key column.
//
// Every table here is one a REST write of BaSyx Go 1.1.5 can change without
// the aas row (measured for #277): asset-information and thumbnail PUT and
// DELETE, submodel-reference POST and DELETE, and a shell PUT that changes
// only a specificAssetId or a reference's referredSemanticId.
type sideLink struct{ pk, parent, up string }

var sideLinks = map[string]sideLink{
	"asset_information":              {pk: "asset_information_id", parent: "asset_information_id", up: "aas"},
	"thumbnail_file_element":         {pk: "id", parent: "id", up: "aas"},
	"aas_submodel_reference":         {pk: "id", parent: "aas_id", up: "aas"},
	"aas_submodel_reference_key":     {pk: "id", parent: "reference_id", up: "aas_submodel_reference"},
	"aas_submodel_reference_payload": {pk: "id", parent: "reference_id", up: "aas_submodel_reference"},
	// asset_information_id is NULL on rows of the AAS registry and the
	// discovery service, which share the table (sideWalker.walk).
	"specific_asset_id":         {pk: "id", parent: "asset_information_id", up: "aas"},
	"specific_asset_id_payload": {pk: "specific_asset_id", parent: "specific_asset_id", up: "specific_asset_id"},
	// The externalSubjectId's reference row has the id of its
	// specific_asset_id row, so its keys and payload point there directly.
	"specific_asset_id_external_subject_id_reference":         {pk: "id", parent: "id", up: "specific_asset_id"},
	"specific_asset_id_external_subject_id_reference_key":     {pk: "id", parent: "reference_id", up: "specific_asset_id"},
	"specific_asset_id_external_subject_id_reference_payload": {pk: "id", parent: "reference_id", up: "specific_asset_id"},
	"specific_asset_id_supplemental_semantic_id_reference":    {pk: "id", parent: "specific_asset_id_id", up: "specific_asset_id"},
	"specific_asset_id_supplemental_semantic_id_reference_key": {
		pk: "id", parent: "reference_id", up: "specific_asset_id_supplemental_semantic_id_reference",
	},
	"specific_asset_id_supplemental_semantic_id_reference_payload": {
		pk: "id", parent: "reference_id", up: "specific_asset_id_supplemental_semantic_id_reference",
	},
}

// walkResult is where a side row's way to its shell ends in one state.
type walkResult int

const (
	// walkShell: the walk reached a shell surrogate.
	walkShell walkResult = iota
	// walkAbsent: a row on the way is not in this state.
	walkAbsent
	// walkNotShell: the row belongs to no shell (a registry or discovery
	// specificAssetId).
	walkNotShell
)

// sideWalker follows a side row to its shell's surrogate. The commit's own
// tuples come first, so rows the commit inserts together with their parents
// need no query; a delete tuple under the default replica identity carries
// only the primary key, and its parent comes from the state.
type sideWalker struct {
	// parents maps table and primary key to the parent column's value, from
	// the commit's tuples that carry it; "" is NULL.
	parents map[string]map[string]string
}

func newSideWalker(changes []cdc.Change) sideWalker {
	w := sideWalker{parents: map[string]map[string]string{}}
	for _, c := range changes {
		link, ok := sideLinks[c.Table]
		if !ok {
			continue
		}
		pk := string(c.Columns[link.pk])
		parent, known := tupleParent(c, link)
		if pk == "" || !known {
			continue
		}
		if w.parents[c.Table] == nil {
			w.parents[c.Table] = map[string]string{}
		}
		w.parents[c.Table][pk] = parent
	}
	return w
}

// tupleParent reads the parent column from a change's tuple. known is false
// when the tuple does not say: a delete under the default replica identity
// carries the key columns only.
func tupleParent(c cdc.Change, link sideLink) (parent string, known bool) {
	if v := string(c.Columns[link.parent]); v != "" {
		return v, true
	}
	if c.Type != cdc.Delete && c.States[link.parent] == cdc.ColumnNull {
		return "", true
	}
	return "", false
}

// walk follows change c to its shell's surrogate in state s.
func (w sideWalker) walk(ctx context.Context, s stateReader, c cdc.Change) (string, walkResult, error) {
	table := c.Table
	link := sideLinks[table]
	pk := string(c.Columns[link.pk])
	parent, known := tupleParent(c, link)
	for {
		if !known {
			if pk == "" {
				return "", walkAbsent, nil
			}
			p, found, err := s.parentOf(ctx, table, pk)
			if err != nil {
				return "", walkAbsent, err
			}
			if !found {
				return "", walkAbsent, nil
			}
			parent = p
		}
		if parent == "" {
			// Only specific_asset_id.asset_information_id is nullable.
			return "", walkNotShell, nil
		}
		if link.up == "aas" {
			return parent, walkShell, nil
		}
		table, pk = link.up, parent
		link = sideLinks[table]
		parent, known = w.parents[table][pk]
	}
}

// sideDerivation is one AasUpdated per distinct shell whose side rows a
// commit wrote without its aas row. A change whose shell resolves not from
// the replica before the commit (a row this commit created, parents first) is
// resolved after it.
type sideDerivation struct {
	d    *Deriver
	ts   time.Time
	walk sideWalker
	// skipSurrogates and skipIDs name the shells whose aas row the commit
	// writes: their event carries the whole shell already.
	skipSurrogates map[string]bool
	skipIDs        map[string]bool
	ids            []string
	seen           map[string]bool
	deferred       []deferredChange
}

// deferredChange is a change resolved again after the commit. surrogate is
// the shell the walk reached before the commit, if any: a deleted row is gone
// afterwards, and its shell is still owed an event, or a divergence report.
type deferredChange struct {
	c         cdc.Change
	surrogate string
}

func (s *sideDerivation) empty() bool { return len(s.ids) == 0 && len(s.deferred) == 0 }

func (s *sideDerivation) add(id string) {
	if !s.seen[id] && !s.skipIDs[id] {
		s.seen[id] = true
		s.ids = append(s.ids, id)
	}
}

func (s *sideDerivation) resolve(ctx context.Context, pre stateReader, changes []cdc.Change) error {
	for _, c := range changes {
		if _, ok := sideLinks[c.Table]; !ok {
			continue
		}
		surrogate, res, err := s.walk.walk(ctx, pre, c)
		if err != nil {
			return fmt.Errorf("resolve shell of a %s change: %w", c.Table, err)
		}
		switch {
		case res == walkNotShell, res == walkShell && s.skipSurrogates[surrogate]:
			continue
		case res == walkAbsent:
			s.deferred = append(s.deferred, deferredChange{c: c})
			continue
		}
		id, found, err := pre.aasIDBySurrogate(ctx, surrogate)
		if err != nil {
			return fmt.Errorf("resolve shell of a %s change: %w", c.Table, err)
		}
		if !found {
			s.deferred = append(s.deferred, deferredChange{c: c, surrogate: surrogate})
			continue
		}
		s.add(id)
	}
	return nil
}

func (s *sideDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	post := s.d.reader(q)
	for _, dc := range s.deferred {
		c := dc.c
		surrogate, res, err := s.walk.walk(ctx, post, c)
		if err != nil {
			return nil, fmt.Errorf("resolve shell of a %s change after the commit: %w", c.Table, err)
		}
		if res == walkAbsent && dc.surrogate != "" {
			surrogate, res = dc.surrogate, walkShell
		}
		switch {
		case res == walkNotShell, res == walkShell && s.skipSurrogates[surrogate]:
			continue
		case res == walkAbsent:
			s.d.log.Debug("postgres/aas: side-table change resolves to no shell in either state", "table", c.Table)
			continue
		}
		id, found, err := post.aasIDBySurrogate(ctx, surrogate)
		if err != nil {
			return nil, fmt.Errorf("resolve shell of a %s change after the commit: %w", c.Table, err)
		}
		if !found {
			if err := s.d.missingShell(ctx, c.Table, surrogate); err != nil {
				return nil, err
			}
			continue
		}
		s.add(id)
	}
	events := make([]event.Event, 0, len(s.ids))
	for _, id := range s.ids {
		shell, err := post.readShell(ctx, id)
		if err != nil && s.d.ReadsLive && (errors.Is(err, readapi.ErrNotFound) || errors.Is(err, pgx.ErrNoRows)) {
			// On the primary as it is now, a later commit may have deleted
			// the shell that Resolve found.
			s.d.log.WarnContext(ctx, "postgres/aas: shell not on the primary any more (SOURCE_CONTENT_READ=live), skipping", "aas_id", id)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read shell %q after a side-table change: %w", id, err)
		}
		events = append(events, &event.AasEvent{Type: event.AasUpdated, AAS: shell, Timestamp: s.ts})
	}
	return events, nil
}

// missingShell handles a side row whose shell row the state after the commit
// does not have. On the replica that is divergence: both states hold whole
// commits of a primary that enforces its foreign keys, and a commit without
// an aas row neither creates nor deletes a shell, so a side row without its
// shell cannot come from the primary. The strict apply does not catch it,
// because a side row applies with foreign keys off. It stops the engine with
// ErrDiverged. With SOURCE_CONTENT_READ=live the state is the primary as it
// is now, where a later commit may have deleted the shell; it warns and
// returns nil, and the caller skips the row.
func (d *Deriver) missingShell(ctx context.Context, table, surrogate string) error {
	if d.ReadsLive {
		d.log.WarnContext(ctx, "postgres/aas: side row's shell not on the primary any more (SOURCE_CONTENT_READ=live), skipping",
			"table", table, "aas_surrogate", surrogate)
		return nil
	}
	return fmt.Errorf("a %s row belongs to shell surrogate %s, which the replica does not have; "+
		"re-seed it by deleting the adapter_replica_state row in the replica and restarting with SOURCE_REPLICA_RESEED=1: %w",
		table, surrogate, replica.ErrDiverged)
}

func newMinimalAAS(id string) aastypes.IAssetAdministrationShell {
	return aastypes.NewAssetAdministrationShell(id, aastypes.NewAssetInformation(aastypes.AssetKindInstance))
}
