package route

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// snapshotDiffer is the memory behind SME expansion: it keeps the last-seen
// top-level elements of every subscribed submodel, so an SmUpdated carrying
// the whole submodel can be broken down into one SmeUpdated or SmeDeleted per
// changed element.
//
// It is fed from the pipeline's own stream, in that stream's order, because a
// diff is only correct against the previous event this pipeline saw.
//
// The zero value is ready to use. The memory is lost on restart: the first
// SmUpdated after a restart, or after a new subscription, has nothing to diff
// against and stays submodel-granular, which at-least-once delivery absorbs.
type snapshotDiffer struct {
	mu    sync.RWMutex
	snaps map[string]*submodelSnapshot
}

// has reports whether a snapshot of submodelID is held.
func (d *snapshotDiffer) has(submodelID string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.snaps[submodelID]
	return ok
}

// evict drops the snapshot of submodelID, if any.
func (d *snapshotDiffer) evict(submodelID string) {
	d.mu.Lock()
	delete(d.snaps, submodelID)
	d.mu.Unlock()
}

// store installs snap as submodelID's snapshot.
func (d *snapshotDiffer) store(submodelID string, snap *submodelSnapshot) {
	d.mu.Lock()
	if d.snaps == nil {
		d.snaps = make(map[string]*submodelSnapshot)
	}
	d.snaps[submodelID] = snap
	d.mu.Unlock()
}

// observe keeps the snapshot of submodelID in step with sme:
//   - SmCreated / SmUpdated with a full submodel → store snapshot
//   - SmDeleted → evict
//   - SME-level events → patch the cached element (sources may emit them
//     natively, e.g. the MongoDB pre-image expansion and the PostgreSQL
//     WAL adapter; without patching, a later SmUpdated would be diffed
//     against a stale snapshot and re-report those element changes)
//
// Only subscribed submodels are kept (subscribed: the Index has a
// registration observing submodelID): unsubscribed submodels never route
// anything, so keeping them would only grow the memory with the whole active
// stream. A snapshot found for a meanwhile-unsubscribed submodel is evicted
// (safety net alongside the Index's OnTargetUnobserved hook).
func (d *snapshotDiffer) observe(sme *event.SubmodelEvent, submodelID string, subscribed bool) {
	if !subscribed {
		// Read-lock existence check first: the whole unmatched stream passes
		// through here, and it must not serialize on the write lock.
		if d.has(submodelID) {
			d.evict(submodelID)
		}
		return
	}
	// TOCTOU window: the maintainer may unregister the submodel (and fire the
	// eviction hook) between the caller's subscription check and the store
	// below, leaving a snapshot behind. The lazy eviction on this submodel's
	// next event repairs it; the snapshot holds the last-seen state, so a
	// diff against it after a re-subscription stays semantically correct.
	switch sme.Type {
	case event.SmDeleted:
		d.evict(submodelID)

	case event.SmCreated, event.SmUpdated:
		if sme.Submodel == nil {
			return
		}
		snap, err := snapshotFromSubmodel(sme.Submodel)
		if err != nil {
			return
		}
		d.store(submodelID, snap)

	case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		d.patch(sme, submodelID)
	}
}

// patch keeps an existing snapshot in sync with a native SME event. The
// snapshot is keyed by top-level idShort, so a nested element path cannot be
// patched — the whole snapshot is evicted instead (the next SmUpdated then
// falls back to submodel-granular routing rather than diffing against stale
// state). A missing snapshot stays missing: the memory is only populated from
// full-submodel events.
func (d *snapshotDiffer) patch(sme *event.SubmodelEvent, submodelID string) {
	path := sme.ElementIDShortPath
	if path == "" {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	snap, ok := d.snaps[submodelID]
	if !ok {
		return
	}
	// "." and "/" mark a nested path; "[" marks an AASd-128
	// SubmodelElementList index (e.g. "SML_1[0]") — both cases are top-level
	// idShort keys the snapshot cannot address, not the keyed idShort itself.
	if strings.ContainsAny(path, "./[") {
		delete(d.snaps, submodelID)
		return
	}
	if sme.Type == event.SmeDeleted {
		delete(snap.elements, path)
		return
	}
	if sme.Element == nil {
		delete(d.snaps, submodelID)
		return
	}
	m, err := jsonization.ToJsonable(sme.Element)
	if err != nil {
		delete(d.snaps, submodelID)
		return
	}
	data, err := json.Marshal(m)
	if err != nil {
		delete(d.snaps, submodelID)
		return
	}
	snap.elements[path] = data
}

// expand breaks the SmUpdated sme down into one event per top-level element
// that differs from the held snapshot: SmeCreated with the current element
// when the snapshot does not hold it, SmeUpdated with the current element
// when it changed, or SmeDeleted with the snapshot's copy as PriorElement
// when the element is gone. It also returns the snapshot of sme's submodel it diffed with, for
// the caller to store once the expansion was used. Both are nil when there is
// no snapshot to diff against, the submodel cannot be snapshotted, or nothing
// changed. expand does not change the held snapshot.
func (d *snapshotDiffer) expand(sme *event.SubmodelEvent, submodelID string) ([]*event.SubmodelEvent, *submodelSnapshot) {
	d.mu.RLock()
	prev, ok := d.snaps[submodelID]
	d.mu.RUnlock()
	if !ok {
		return nil, nil
	}

	curr, err := snapshotFromSubmodel(sme.Submodel)
	if err != nil {
		return nil, nil
	}

	changed := prev.changedIDs(curr)
	if len(changed) == 0 {
		return nil, nil
	}

	out := make([]*event.SubmodelEvent, 0, len(changed))
	for _, idShort := range changed {
		smEvent := &event.SubmodelEvent{
			Type:               event.SmeUpdated,
			SubmodelID:         submodelID,
			ElementIDShortPath: idShort,
			// The expanded update's submodel is the post-image of every
			// derived element event, as the sources attach it: the
			// observable perspective extracts an observed ancestor from it.
			// Element payloads never read it.
			Submodel:  sme.Submodel,
			Timestamp: sme.Timestamp,
		}
		// Find the element in the current submodel for the payload. Absent
		// means the element was removed in this update: emit its deletion.
		for _, el := range sme.Submodel.SubmodelElements() {
			if el == nil {
				continue
			}
			if s := el.IDShort(); s != nil && *s == idShort {
				smEvent.Element = el
				break
			}
		}
		if _, existed := prev.elements[idShort]; !existed {
			// Added by this update. The MongoDB pre-image diff reports the
			// same case as SmeCreated, and a BasicEventElement restricted to
			// create must receive it.
			smEvent.Type = event.SmeCreated
		}
		if smEvent.Element == nil {
			smEvent.Type = event.SmeDeleted
			// The cached snapshot is the deleted element's pre-image: it types
			// the reference key and supplies the semanticId.
			smEvent.PriorElement = prev.element(idShort)
		}
		out = append(out, smEvent)
	}
	return out, curr
}

// submodelSnapshot stores the JSON-serialised submodel elements keyed by
// idShort, used for change detection in cache-based SME expansion.
type submodelSnapshot struct {
	elements map[string][]byte
}

// changedIDs returns the idShort values whose element differs between the
// cached snapshot and other, including elements removed in other (an observed
// element's removal must surface as a delete — dropping it would break the
// observable perspective's "a real deletion is never lost" contract).
// Comparison is by raw JSON bytes.
func (s *submodelSnapshot) changedIDs(other *submodelSnapshot) []string {
	var changed []string
	for id := range s.elements {
		if _, exists := other.elements[id]; !exists {
			changed = append(changed, id)
		}
	}
	for id, newBytes := range other.elements {
		oldBytes, exists := s.elements[id]
		if !exists || len(oldBytes) != len(newBytes) {
			changed = append(changed, id)
			continue
		}
		// Compare byte-by-byte. Inlined to avoid bytes.Equal overhead at scale.
		different := false
		for i := range oldBytes {
			if oldBytes[i] != newBytes[i] {
				different = true
				break
			}
		}
		if different {
			changed = append(changed, id)
		}
	}
	return changed
}

// snapshotFromSubmodel builds a submodelSnapshot from an ISubmodel by
// serialising each SubmodelElement to JSON via the SDK.
func snapshotFromSubmodel(sm aastypes.ISubmodel) (*submodelSnapshot, error) {
	elems := sm.SubmodelElements()
	snap := &submodelSnapshot{
		elements: make(map[string][]byte, len(elems)),
	}
	for _, el := range elems {
		if el == nil {
			// expand skips nil elements too; a nil here must not panic the
			// pipeline.
			continue
		}
		id := el.IDShort()
		if id == nil || *id == "" {
			continue
		}
		m, err := jsonization.ToJsonable(el)
		if err != nil {
			return nil, fmt.Errorf("jsonize element %s: %w", *id, err)
		}
		data, err := json.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("marshal element %s: %w", *id, err)
		}
		snap.elements[*id] = data
	}
	return snap, nil
}

// element decodes the cached JSON of the element idShort back into an SDK
// element. Nil when the snapshot does not hold it or it no longer decodes.
func (s *submodelSnapshot) element(idShort string) aastypes.ISubmodelElement {
	data, ok := s.elements[idShort]
	if !ok {
		return nil
	}
	var m any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil
	}
	el, err := jsonization.SubmodelElementFromJsonable(m)
	if err != nil {
		return nil
	}
	return el
}
