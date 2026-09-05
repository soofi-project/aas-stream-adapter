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

	// See seedIdentityIndex for why the reopen happens at all: the bulk load
	// runs against a NoSync store, which must not be left in charge of a
	// streaming position.
	if err := store.Close(); err != nil {
		return nil, fmt.Errorf("postgres/submodel: close identity index before seeding: %w", err)
	}
	log.Info("postgres/submodel: identity index needs a full scan", "reason", string(reason), "index", path)
	store, result, err := seedIdentityIndex(ctx, streamer, path, log)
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

// seedIdentityIndex rebuilds the index at path from a full scan and reopens it
// for streaming. The caller must have closed the previous store first: bbolt's
// exclusive file lock would make the NoSync open below fail.
//
// The bulk load runs against a NoSync store: a crash mid-seed means re-seeding
// either way, so an fsync per batch buys nothing. Streaming must not run that
// way — the position and the entries it vouches for have to reach the disk
// together — hence the reopen afterwards. Both openIndex's first seed and the
// crash-window recovery in reconcileIndex go through here so the sequence
// cannot drift between the two paths.
func seedIdentityIndex(ctx context.Context, streamer *cdc.WalStreamer, path string, log *slog.Logger) (*identity.Store, identity.SeedResult, error) {
	store, err := identity.Open(path, identity.Options{NoSync: true})
	if err != nil {
		return nil, identity.SeedResult{}, err
	}
	result, seedErr := identity.Seed(ctx, streamer.QueryPool(), store, identity.SeedConfig{Logger: log})
	if closeErr := store.Close(); closeErr != nil && seedErr == nil {
		seedErr = fmt.Errorf("postgres/submodel: close identity index after seeding: %w", closeErr)
	}
	if seedErr != nil {
		return nil, identity.SeedResult{}, seedErr
	}
	store, err = identity.Open(path, identity.Options{})
	if err != nil {
		return nil, identity.SeedResult{}, err
	}
	return store, result, nil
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

// stageIndex advances the identity index by one source transaction — into the
// staging overlay, not yet onto disk.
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
// The staging is what extends that property across a crash. A's events become
// durable in the broker after this call, so writing A to bbolt here would leave
// the index one transaction ahead of the position a restart resumes from — and
// the replayed A would resolve against an index that already holds A. So the
// entries wait in memory until ConfirmCheckpoint reports A's checkpoint stored;
// a crash before that simply discards them, leaving both positions level. See
// pending.go.
func (a *Adapter) stageIndex(tg cdc.TxGroup) error {
	if a.index == nil {
		return nil
	}
	return a.pending.stage(tg, a.index)
}

// flushIndex writes every staged transaction whose checkpoint is now durable.
// Called from ConfirmCheckpoint, i.e. from mirror.Run's goroutine.
//
// Everything that lands goes into a single store transaction, including the
// position. Entries that landed without their position would, after a crash,
// leave the index claiming to be further along than it is.
func (a *Adapter) flushIndex(lsn pglogrepl.LSN) error {
	if a.index == nil {
		return nil
	}
	return a.pending.confirm(lsn, a.index)
}

// applySubmodelChange maintains the surrogate→identifier mapping. Every tuple
// carries both columns: submodel runs under REPLICA IDENTITY FULL, so even a
// delete is self-describing.
//
// The Mutator is the staging recorder while the transaction is unconfirmed and
// the store's Writer when it is flushed — one description of what a change
// means for the index, used by both.
func applySubmodelChange(w identity.Mutator, c cdc.Change) error {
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
func applyElementChange(w identity.Mutator, c cdc.Change) error {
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
	// idshort_path is varlena (TOASTable) like the value/min/max text columns
	// walvalues.go documents this same ambiguity for: an absent key means
	// NULL or unchanged-TOAST, never a genuine empty path. Skipping the write
	// leaves whatever this root already has indexed intact instead of
	// clobbering it with an empty string.
	raw, ok := c.Columns["idshort_path"]
	if !ok {
		return nil
	}
	return w.PutElementPath(id, string(raw))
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
//
// The staging overlay is consulted first: it holds the transactions that are
// emitted but not yet confirmed durable, which on disk are still absent. A
// tombstone there is a miss, not a reason to fall through — the older entry
// bbolt still carries describes a row that no longer exists.
func (a *Adapter) indexSMEOwner(smeID string) (smID, rootID string, ok bool) {
	if a.index == nil {
		return "", "", false
	}
	id, ok := parseSurrogate(smeID)
	if !ok {
		return "", "", false
	}
	elem, hit, tombstone := a.pending.lookupElement(id)
	if tombstone {
		return "", "", false
	}
	if !hit {
		var (
			found bool
			err   error
		)
		elem, found, err = a.index.Element(id)
		if err != nil {
			a.log.Warn("postgres/submodel: identity index read failed", "sme_id", smeID, "error", err)
			return "", "", false
		}
		if !found {
			return "", "", false
		}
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
	if smID, hit, tombstone := a.pending.lookupSubmodel(surrogate); hit {
		return smID, !tombstone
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
	if path, hit, tombstone := a.pending.lookupPath(id); hit {
		if tombstone {
			a.noteIndexMiss("element path", "root_id", rootID)
			return ""
		}
		return path
	}
	path, found, err := a.index.ElementPath(id)
	if err != nil {
		a.log.Warn("postgres/submodel: identity index read failed", "root_id", rootID, "error", err)
		return ""
	}
	if !found {
		a.noteIndexMiss("element path", "root_id", rootID)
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

// warnIfStartingBehindIndex reports the one case that remains: a fresh seed's
// anchor. A scan can only be anchored at the position it was taken from, i.e.
// at *now*, while the event checkpoint lives in the broker and can be older.
// Replay then runs transactions committed before the anchor against an index
// that already holds the anchor's state, so those events are addressed as of
// too late a moment — the same class of error as the query, over a bounded
// window.
//
// Streaming cannot produce this state any more: entries are written only once
// their transaction's checkpoint is durable (see stageIndex), so the index
// position never overtakes the resume point. What is left is the seed, whose
// anchor is not a checkpoint at all, and it is reported loudly here rather than
// left to be discovered in the events.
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

// reconcileIndex checks the identity index against the broker checkpoint before
// streaming resumes, and re-seeds when the checkpoint has run ahead of it.
//
// The two positions move together by construction — a transaction is written to
// the index exactly when its checkpoint is confirmed durable (see stageIndex
// and ConfirmCheckpoint) — so a checkpoint ahead of the index is not a harmless
// lag but the crash window this recovery exists for: the broker durably stored
// the checkpoint of a transaction whose index write never landed. That window
// is now a single bbolt fsync wide rather than a whole broker round-trip, but
// it cannot be closed entirely: two stores cannot be made durable atomically.
// The index would then quietly miss that transaction's identity updates
// forever, which is exactly the defect the index exists to remove. A full scan
// is the only way to recover, since the log between the two positions has
// already been published past.
//
// The opposite direction — the index ahead of the checkpoint — no longer occurs
// in the steady state; only a fresh seed's anchor produces it, and
// warnIfStartingBehindIndex reports that.
func (a *Adapter) reconcileIndex(ctx context.Context, startLSN pglogrepl.LSN) error {
	if a.index == nil || startLSN == 0 {
		return nil
	}
	pos, found, err := a.index.Position()
	if err != nil || !found {
		return nil
	}
	indexLSN := pglogrepl.LSN(pos)
	if startLSN <= indexLSN {
		a.warnIfStartingBehindIndex(startLSN)
		return nil
	}

	path := a.index.Path()
	a.log.Warn("postgres/submodel: identity index is behind the broker checkpoint; re-seeding from a full scan",
		"start_lsn", startLSN, "index_lsn", indexLSN, "behind_bytes", uint64(startLSN)-uint64(indexLSN), "index", path)
	if err := a.index.Close(); err != nil {
		return fmt.Errorf("postgres/submodel: close identity index before re-seed: %w", err)
	}
	// The closed store is dead; a failed re-seed leaves the adapter without an
	// index (which Start reports as a startup error) rather than holding a
	// handle to a closed database.
	a.index = nil
	store, result, err := seedIdentityIndex(ctx, a.streamer, path, a.log)
	if err != nil {
		return fmt.Errorf("postgres/submodel: re-seed identity index: %w", err)
	}
	a.index = store
	a.log.Info("postgres/submodel: identity index re-seeded",
		"index", path,
		"anchor_lsn", result.LSN,
		"elements", result.Elements,
		"paths", result.Paths,
		"submodels", result.Submodels,
		"duration", result.Duration)
	// The re-seeded index is anchored at now, ahead of the checkpoint again, so
	// the replay window [startLSN, anchor] is the same bounded, warned case as a
	// cold-start seed with a pre-existing broker checkpoint.
	a.warnIfStartingBehindIndex(startLSN)
	return nil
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
