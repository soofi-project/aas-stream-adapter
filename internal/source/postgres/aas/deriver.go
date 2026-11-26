// Package aas derives AssetAdministrationShell events from BaSyx Go's
// normalised schema, inside the replica engine: identity from the replica
// before the commit, content from after it.
package aas

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// SourceName labels this stream's spans and logs.
const SourceName = "postgresql-aas-repo"

// ReplicaIdentityFullTables need REPLICA IDENTITY FULL on the primary, as a
// cross-check: the replica resolves deletes from its own pre-apply rows.
var ReplicaIdentityFullTables = []string{"aas", "aas_submodel_reference", "aas_submodel_reference_key"}

// Deriver derives the shell stream's events.
type Deriver struct {
	log *slog.Logger
	// reader is a test seam; production reads through dbReader.
	reader func(q pgq.Querier) stateReader
}

// NewDeriver returns a Deriver.
func NewDeriver(log *slog.Logger) *Deriver {
	if log == nil {
		log = slog.Default()
	}
	return &Deriver{log: log, reader: newDBReader}
}

var _ replica.Deriver = (*Deriver)(nil)

// stateReader is what derivation asks of one state of the replica. found is
// false when the row does not exist in that state.
type stateReader interface {
	aasIDBySurrogate(ctx context.Context, surrogate string) (string, bool, error)
	aasIDByReference(ctx context.Context, referenceID string) (string, bool, error)
	readShell(ctx context.Context, aasID string) (aastypes.IAssetAdministrationShell, error)
}

type dbReader struct{ q pgq.Querier }

func newDBReader(q pgq.Querier) stateReader { return dbReader{q: q} }

func notFound(id string, err error) (string, bool, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return id, err == nil, err
}

func (r dbReader) aasIDBySurrogate(ctx context.Context, s string) (string, bool, error) {
	return notFound(resolveAasIDFromSurrogate(ctx, r.q, s))
}

func (r dbReader) aasIDByReference(ctx context.Context, ref string) (string, bool, error) {
	return notFound(resolveAasIDFromSubmodelReferenceKey(ctx, r.q, ref))
}

func (r dbReader) readShell(ctx context.Context, aasID string) (aastypes.IAssetAdministrationShell, error) {
	return readFullAAS(ctx, r.q, aasID)
}

// Resolve implements replica.Deriver.
func (d *Deriver) Resolve(ctx context.Context, q pgq.Querier, tg cdc.TxGroup) (replica.Derivation, error) {
	pre := d.reader(q)
	if tg.Tables["aas"] {
		roots, err := classifyShells(ctx, pre, tg.Changes)
		if err != nil {
			return nil, err
		}
		return &shellDerivation{d: d, roots: roots, ts: tg.CommitTime}, nil
	}
	return d.resolveSideTables(ctx, pre, tg)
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

// sideRef is a side-table change's pointer to its shell.
type sideRef struct {
	byReference bool
	key         string
}

func sideRefOf(c cdc.Change) (sideRef, bool) {
	switch c.Table {
	case "asset_information":
		return sideRef{key: string(c.Columns["asset_information_id"])}, true
	case "aas_submodel_reference":
		return sideRef{key: string(c.Columns["aas_id"])}, true
	case "aas_submodel_reference_key":
		return sideRef{byReference: true, key: string(c.Columns["reference_id"])}, true
	}
	return sideRef{}, false
}

func (r sideRef) resolve(ctx context.Context, s stateReader) (string, bool, error) {
	if r.key == "" {
		return "", false, nil
	}
	if r.byReference {
		return s.aasIDByReference(ctx, r.key)
	}
	return s.aasIDBySurrogate(ctx, r.key)
}

// resolveSideTables handles a commit that wrote asset_information or the
// submodel references without the aas row — written independently of it, so
// without the shell's own tuple. Each distinct shell touched gets one
// AasUpdated. A change whose shell resolves neither from the replica before
// the commit (a reference this commit created, keys first) is resolved after
// it.
func (d *Deriver) resolveSideTables(ctx context.Context, pre stateReader, tg cdc.TxGroup) (replica.Derivation, error) {
	sd := &sideDerivation{d: d, ts: tg.CommitTime, seen: map[string]bool{}}
	for _, c := range tg.Changes {
		ref, ok := sideRefOf(c)
		if !ok {
			continue
		}
		id, found, err := ref.resolve(ctx, pre)
		if err != nil {
			return nil, fmt.Errorf("resolve shell of a %s change: %w", c.Table, err)
		}
		if !found {
			sd.deferred = append(sd.deferred, ref)
			continue
		}
		sd.add(id)
	}
	return sd, nil
}

type sideDerivation struct {
	d        *Deriver
	ts       time.Time
	ids      []string
	seen     map[string]bool
	deferred []sideRef
}

func (s *sideDerivation) add(id string) {
	if !s.seen[id] {
		s.seen[id] = true
		s.ids = append(s.ids, id)
	}
}

func (s *sideDerivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	post := s.d.reader(q)
	for _, ref := range s.deferred {
		id, found, err := ref.resolve(ctx, post)
		if err != nil {
			return nil, err
		}
		if !found {
			s.d.log.Debug("postgres/aas: side-table change resolves to no shell in either state", "key", ref.key)
			continue
		}
		s.add(id)
	}
	events := make([]event.Event, 0, len(s.ids))
	for _, id := range s.ids {
		shell, err := post.readShell(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("read shell %q after a side-table change: %w", id, err)
		}
		events = append(events, &event.AasEvent{Type: event.AasUpdated, AAS: shell, Timestamp: s.ts})
	}
	return events, nil
}

func newMinimalAAS(id string) aastypes.IAssetAdministrationShell {
	return aastypes.NewAssetAdministrationShell(id, aastypes.NewAssetInformation(aastypes.AssetKindInstance))
}
