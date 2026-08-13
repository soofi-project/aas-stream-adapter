package submodel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/jackc/pglogrepl"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/identity"
)

// openIndex opens the identity index for one replication slot, seeding it from
// a full scan when it cannot be resumed.
//
// The file is named after the slot rather than configured directly because
// bbolt holds an exclusive lock on it, and the adapter, the bridge pipeline and
// the bridge's index maintainer are separate instances with distinct slots that
// share one data volume. A single configured file name would let the first
// instance start and leave the others failing after the lock timeout.
//
// Order matters: the caller must have created the replication slot first, since
// the seed decision compares the index's position against the slot's restart
// position — the oldest WAL the server still keeps for it. An index older than
// that cannot catch up incrementally, because the log that would let it has
// already been recycled.
func openIndex(ctx context.Context, streamer *cdc.WalStreamer, dir, slotName string, log *slog.Logger) (*identity.Store, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("identity index directory is required (IDENTITY_INDEX_DIR)")
	}
	path := filepath.Join(dir, "identity-"+slotName+".db")

	store, err := identity.Open(path, identity.Options{})
	if err != nil {
		return nil, err
	}

	anchor, err := seedComparisonLSN(ctx, streamer, slotName)
	if err != nil {
		_ = store.Close()
		return nil, err
	}

	needsSeed, reason, err := identity.NeedsSeed(store, anchor)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("postgres/submodel: decide on identity index seed: %w", err)
	}
	if !needsSeed {
		pos, _, _ := store.Position()
		log.Info("postgres/submodel: identity index resumed",
			"index", path, "position", pglogrepl.LSN(pos), "slot", slotName)
		return store, nil
	}

	// The bulk load runs against a NoSync store: a crash mid-seed means
	// re-seeding either way, so an fsync per batch buys nothing. Streaming must
	// not run that way — the position and the entries it vouches for have to
	// reach the disk together — hence the reopen afterwards.
	if err := store.Close(); err != nil {
		return nil, fmt.Errorf("postgres/submodel: close identity index before seeding: %w", err)
	}
	store, err = identity.Open(path, identity.Options{NoSync: true})
	if err != nil {
		return nil, err
	}
	log.Info("postgres/submodel: identity index needs a full scan", "reason", string(reason), "index", path)
	result, seedErr := identity.Seed(ctx, streamer.QueryPool(), store, identity.SeedConfig{Logger: log})
	if closeErr := store.Close(); closeErr != nil && seedErr == nil {
		seedErr = fmt.Errorf("postgres/submodel: close identity index after seeding: %w", closeErr)
	}
	if seedErr != nil {
		return nil, seedErr
	}

	store, err = identity.Open(path, identity.Options{})
	if err != nil {
		return nil, err
	}
	log.Info("postgres/submodel: identity index seeded",
		"reason", string(reason),
		"index", path,
		"anchor_lsn", result.LSN,
		"elements", result.Elements,
		"paths", result.Paths,
		"submodels", result.Submodels,
		"duration", result.Duration)
	return store, nil
}

// seedComparisonLSN is the position an existing index is judged against.
//
// Normally that is the slot's restart_lsn. When the slot reserves no WAL yet —
// it was just created, or it exists with restart_lsn NULL — the comparison
// position is the server's current WAL position, not zero. Zero would read as
// "nothing lies behind me" and let a stale index resume, when in truth
// everything lies behind it: a slot created now reserves WAL from now, so every
// change between the index's position and now is in no log the adapter will
// ever read. Taking "now" instead makes any pre-existing index compare as
// behind-slot, which is exactly right and neutralises a drop-and-recreate of
// the slot without a special case for it.
func seedComparisonLSN(ctx context.Context, streamer *cdc.WalStreamer, slotName string) (pglogrepl.LSN, error) {
	lsn, found, err := identity.SlotRestartLSN(ctx, streamer.QueryPool(), slotName)
	if err != nil {
		return 0, fmt.Errorf("postgres/submodel: %w", err)
	}
	if found {
		return lsn, nil
	}
	var now pglogrepl.LSN
	if err := streamer.QueryPool().QueryRow(ctx, "SELECT pg_current_wal_lsn()").Scan(&now); err != nil {
		return 0, fmt.Errorf("postgres/submodel: read current WAL position for slot %q: %w", slotName, err)
	}
	return now, nil
}

// applyIndex advances the identity index by one source transaction.
//
// It is called after the transaction's events have been emitted, and that order
// is the mechanism, not a detail. While transaction A is being resolved the
// index still holds the state as of A: anything A itself changed is in A's own
// WAL tuples, and anything it did not change is unchanged from before it. A
// following transaction B — a rename, a delete, a restructuring — cannot
// mislead the resolution of A, because B has simply not been applied yet. That
// is what a live query cannot do: it is always current, and current is a
// different database than the one A was committed against.
//
// Everything one transaction writes goes into a single store transaction,
// including the position. Entries that landed without their position would,
// after a crash, leave the index claiming to be further along than it is.
func (a *Adapter) applyIndex(tg cdc.TxGroup) error {
	if a.index == nil {
		return nil
	}
	return a.index.Apply(func(w *identity.Writer) error {
		for _, c := range tg.Changes {
			var err error
			switch c.Table {
			case "submodel":
				err = applySubmodelChange(w, c)
			case "submodel_element":
				err = applyElementChange(w, c)
			}
			if err != nil {
				return err
			}
		}
		return w.SetPosition(uint64(tg.CommitLSN))
	})
}

// applySubmodelChange maintains the surrogate→identifier mapping. Every tuple
// carries both columns: submodel runs under REPLICA IDENTITY FULL, so even a
// delete is self-describing.
func applySubmodelChange(w *identity.Writer, c cdc.Change) error {
	id, ok := parseSurrogate(string(c.Columns["id"]))
	if !ok {
		return nil
	}
	if c.Type == cdc.Delete {
		return w.DeleteSubmodel(id)
	}
	identifier := string(c.Columns["submodel_identifier"])
	if identifier == "" {
		return nil
	}
	return w.PutSubmodel(id, identifier)
}

// applyElementChange maintains the element→owner mapping and, for root
// elements, the idShort path. submodel_element also runs under REPLICA IDENTITY
// FULL, which is what makes maintenance from the log possible at all: without
// it a delete tuple would carry only the primary key and the index could not
// tell which submodel the vanished element belonged to.
//
// Paths are kept for roots only. The adapter resolves any change to its root
// element and rebuilds that, so a nested element's path is never the one an
// event carries.
func applyElementChange(w *identity.Writer, c cdc.Change) error {
	rawID := string(c.Columns["id"])
	id, ok := parseSurrogate(rawID)
	if !ok {
		return nil
	}
	if c.Type == cdc.Delete {
		if err := w.DeleteElement(id); err != nil {
			return err
		}
		return w.DeleteElementPath(id)
	}
	surrogate, ok := parseSurrogate(string(c.Columns["submodel_id"]))
	if !ok {
		return nil
	}
	rootID, ok := parseSurrogate(rootOfSMETuple(rawID, c.Columns["root_sme_id"]))
	if !ok {
		return nil
	}
	if err := w.PutElement(id, identity.Element{SubmodelSurrogate: surrogate, RootID: rootID}); err != nil {
		return err
	}
	if id != rootID {
		return nil
	}
	return w.PutElementPath(id, string(c.Columns["idshort_path"]))
}

// rootOfSMETuple applies BaSyx Go's COALESCE(root_sme_id, id): a NULL
// root_sme_id (absent column in the tuple) means the element is its own root.
// Shared by WAL-tuple resolution and index maintenance so the two cannot drift.
func rootOfSMETuple(id string, rootColumn []byte) string {
	if root := string(rootColumn); root != "" {
		return root
	}
	return id
}

// indexSMEOwner resolves an element id to its owning submodel's business
// identifier and its root element, from the index alone. ok is false on any
// miss — an unparseable id, an absent entry, or an entry whose submodel
// surrogate the index cannot resolve — and the caller falls back to a query.
func (a *Adapter) indexSMEOwner(smeID string) (smID, rootID string, ok bool) {
	if a.index == nil {
		return "", "", false
	}
	id, ok := parseSurrogate(smeID)
	if !ok {
		return "", "", false
	}
	elem, found, err := a.index.Element(id)
	if err != nil {
		a.log.Warn("postgres/submodel: identity index read failed", "sme_id", smeID, "error", err)
		return "", "", false
	}
	if !found {
		return "", "", false
	}
	smID, ok = a.indexSubmodelIdentifierByID(elem.SubmodelSurrogate)
	if !ok {
		return "", "", false
	}
	return smID, strconv.FormatInt(elem.RootID, 10), true
}

// indexSubmodelIdentifier resolves a submodel surrogate from the index alone.
func (a *Adapter) indexSubmodelIdentifier(surrogateID string) (string, bool) {
	if a.index == nil {
		return "", false
	}
	id, ok := parseSurrogate(surrogateID)
	if !ok {
		return "", false
	}
	return a.indexSubmodelIdentifierByID(id)
}

func (a *Adapter) indexSubmodelIdentifierByID(surrogate int64) (string, bool) {
	if a.index == nil {
		return "", false
	}
	smID, found, err := a.index.SubmodelIdentifier(surrogate)
	if err != nil {
		a.log.Warn("postgres/submodel: identity index read failed", "surrogate_id", surrogate, "error", err)
		return "", false
	}
	return smID, found
}

// indexElementPath returns a root element's idShort path as of the transaction
// being processed. Empty means the index cannot answer, and the caller degrades
// to the read-back element's idShort — a live read, and therefore wrong after a
// rename in the same way the removed query was.
func (a *Adapter) indexElementPath(rootID string) string {
	if a.index == nil {
		return ""
	}
	id, ok := parseSurrogate(rootID)
	if !ok {
		return ""
	}
	path, found, err := a.index.ElementPath(id)
	if err != nil {
		a.log.Warn("postgres/submodel: identity index read failed", "root_id", rootID, "error", err)
		return ""
	}
	if !found {
		a.log.Warn("postgres/submodel: identity index has no path for this element, falling back to the read-back idShort",
			"root_id", rootID)
		return ""
	}
	return path
}

// noteIndexMiss records that an identity lookup fell through to a live query.
//
// The fallback is kept because dropping the change would be worse, but it must
// never be quiet: the query answers as of now, which is precisely the defect the
// index exists to remove, so a miss is a symptom to investigate rather than an
// operating mode. Each one warns, and Close reports the total — there is no
// metrics infrastructure in this repo, so the counter is the whole mechanism.
func (a *Adapter) noteIndexMiss(kind string, attrs ...any) {
	a.indexMisses.Add(1)
	a.log.Warn("postgres/submodel: identity index miss, falling back to a live query (answers as of now, not as of the commit)",
		append([]any{"lookup", kind}, attrs...)...)
}

// IndexMisses reports how many identity lookups have fallen back to a live
// query. Zero is the expected steady state.
func (a *Adapter) IndexMisses() int64 { return a.indexMisses.Load() }

// warnIfStartingBehindIndex reports the case the seed anchor cannot cover: the
// index is anchored at the position its scan was taken from, but the event
// checkpoint lives in the broker and can be older. Replay then runs
// transactions committed before the anchor against an index that already holds
// the anchor's state, so those events are addressed as of too late a moment —
// the same class of error as the query, over a bounded window.
//
// The steady state is unaffected: once the index has been maintained from the
// log, its position and the processing position advance together. Only the
// window between a broker checkpoint and a fresh seed's anchor is exposed, and
// it is reported loudly here rather than left to be discovered in the events.
func (a *Adapter) warnIfStartingBehindIndex(startLSN pglogrepl.LSN) {
	if a.index == nil || startLSN == 0 {
		return
	}
	pos, found, err := a.index.Position()
	if err != nil || !found {
		return
	}
	indexLSN := pglogrepl.LSN(pos)
	if startLSN >= indexLSN {
		return
	}
	a.log.Warn("postgres/submodel: resuming behind the identity index; replayed events in this window are addressed as of the index position, not their own commit",
		"start_lsn", startLSN, "index_lsn", indexLSN, "behind_bytes", uint64(indexLSN)-uint64(startLSN))
}

// parseSurrogate decodes a WAL column holding a PostgreSQL bigserial key.
// Anything that is not one — an empty column, a tuple without the key — is a
// miss rather than an error: the callers all have a defined behaviour for
// "unknown", and none of them can do anything useful with a parse failure.
func parseSurrogate(s string) (int64, bool) {
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}
