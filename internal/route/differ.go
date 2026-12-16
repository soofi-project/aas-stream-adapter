package route

import (
	"strings"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/smdiff"
)

// snapshotDiffer is the memory behind SME expansion: it keeps the last-seen
// state of every subscribed submodel, so an SmUpdated carrying the whole
// submodel can be broken down into one SmeCreated, SmeUpdated or SmeDeleted
// per changed element (at smdiff's granularity), plus the SmUpdated itself when the submodel
// also changed outside its elements. The comparison is smdiff's, shared with
// the MongoDB source's pre-image diff, so both break a change down alike.
//
// It is fed from the pipeline's own stream, in that stream's order, because a
// diff is only correct against the previous event this pipeline saw.
//
// The zero value is ready to use. The memory is lost on restart. An SmUpdated
// that carries its PriorSubmodel (PostgreSQL, see event.SubmodelEvent) is
// diffed against that instead, so it breaks down even with no snapshot held.
// Without one, the first SmUpdated after a restart, or after a new
// subscription, has nothing to diff against and stays submodel-granular,
// which at-least-once delivery absorbs.
type snapshotDiffer struct {
	mu    sync.RWMutex
	snaps map[string]*smdiff.Snapshot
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
func (d *snapshotDiffer) store(submodelID string, snap *smdiff.Snapshot) {
	d.mu.Lock()
	if d.snaps == nil {
		d.snaps = make(map[string]*smdiff.Snapshot)
	}
	d.snaps[submodelID] = snap
	d.mu.Unlock()
}

// observe keeps the snapshot of submodelID in step with sme:
//   - SmCreated / SmUpdated with a full submodel → store snapshot (evict when
//     the submodel cannot be snapshotted, so no stale state is diffed later)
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
		snap, err := smdiff.Take(sme.Submodel)
		if err != nil {
			d.evict(submodelID)
			return
		}
		d.store(submodelID, snap)

	case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		d.patch(sme, submodelID)
	}
}

// patch keeps an existing snapshot in sync with a native SME event, at the
// event's idShort path (smdiff descends collections and entities, so a
// nested path is patched in place). An event the snapshot cannot place
// evicts it instead (the next SmUpdated then falls back to
// submodel-granular routing rather than diffing against stale state): a
// path with a list position, which no source reports, an element that does
// not sit under the path it is reported at, or a parent the snapshot does
// not hold as a container. A missing snapshot stays missing: the memory is
// only populated from full-submodel events.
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
	// "[" marks an AASd-128 SubmodelElementList index (e.g. "SML_1[0]"):
	// list items are part of their list's node, not addressable on their
	// own; "/" is no idShort path syntax at all.
	if strings.ContainsAny(path, "/[") {
		delete(d.snaps, submodelID)
		return
	}
	if sme.Type == event.SmeDeleted {
		snap.DeleteElement(path)
		return
	}
	// SetElement checks that the element sits under the path it is
	// reported at; anything else leaves the snapshot in an unknown state.
	if err := snap.SetElement(path, sme.Element); err != nil {
		delete(d.snaps, submodelID)
	}
}

// expansion is the breakdown of one SmUpdated.
type expansion struct {
	// elements holds one event per changed element (smdiff's granularity),
	// deletions first, then creations, then updates, each sorted by path
	// (the MongoDB pre-image diff's order).
	elements []*event.SubmodelEvent
	// restChanged reports that the submodel also changed outside its
	// elements: the SmUpdated itself must then go out after elements, to
	// the whole-submodel observers. With no elements it is the whole
	// change.
	restChanged bool
	// curr is the snapshot of the update, for the caller to store once the
	// expansion was used.
	curr *smdiff.Snapshot
}

// expand breaks the SmUpdated sme down against its PriorSubmodel when
// usePrior is set and sme carries one, else against the held snapshot:
// SmeCreated with the current element when the snapshot does not hold it,
// SmeUpdated with the current element when it changed, or SmeDeleted with
// the snapshot's copy as PriorElement when the element is gone. It returns
// nil when there is no prior state to diff against, the submodel cannot be
// snapshotted, or nothing changed at all. A change outside the elements
// alone is an expansion without element events and with restChanged set:
// the caller then knows the SmUpdated is the submodel's own change and
// routes it to whole-submodel observers only. expand does not change the
// held snapshot.
func (d *snapshotDiffer) expand(sme *event.SubmodelEvent, submodelID string, usePrior bool) *expansion {
	var prev *smdiff.Snapshot
	if usePrior && sme.PriorSubmodel != nil {
		// The source's pre-commit state is exact; an unkeyable one falls
		// back to the snapshot.
		if p, err := smdiff.Take(sme.PriorSubmodel); err == nil {
			prev = p
		}
	}
	if prev == nil {
		d.mu.RLock()
		prev = d.snaps[submodelID]
		d.mu.RUnlock()
	}
	if prev == nil {
		return nil
	}

	curr, err := smdiff.Take(sme.Submodel)
	if err != nil {
		return nil
	}

	changes := smdiff.Compare(prev, curr)
	if !changes.ElementsChanged() && !changes.RestChanged {
		return nil
	}

	newEvent := func(typ event.SubmodelEventType, idShort string) *event.SubmodelEvent {
		return &event.SubmodelEvent{
			Type:               typ,
			SubmodelID:         submodelID,
			ElementIDShortPath: idShort,
			// The expanded update's submodel is the post-image of every
			// derived element event, as the sources attach it: the
			// observable perspective extracts an observed ancestor from it.
			// Element payloads never read it.
			Submodel:  sme.Submodel,
			Timestamp: sme.Timestamp,
		}
	}
	x := &expansion{restChanged: changes.RestChanged, curr: curr}
	for _, id := range changes.Deleted {
		e := newEvent(event.SmeDeleted, id)
		// The prior state is the deleted element's pre-image: it types the
		// reference key and supplies the semanticId.
		e.PriorElement = prev.Element(id)
		e.AncestorKeyTypes = prev.AncestorKeyTypes(id)
		x.elements = append(x.elements, e)
	}
	for _, id := range changes.Created {
		// Added by this update. The MongoDB pre-image diff reports the same
		// case as SmeCreated, and a BasicEventElement restricted to create
		// must receive it.
		e := newEvent(event.SmeCreated, id)
		e.Element = smdiff.FindElement(sme.Submodel, id)
		e.AncestorKeyTypes = curr.AncestorKeyTypes(id)
		x.elements = append(x.elements, e)
	}
	for _, id := range changes.Updated {
		e := newEvent(event.SmeUpdated, id)
		e.Element = smdiff.FindElement(sme.Submodel, id)
		e.AncestorKeyTypes = curr.AncestorKeyTypes(id)
		x.elements = append(x.elements, e)
	}
	return x
}
