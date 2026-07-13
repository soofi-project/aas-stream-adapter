package route

import (
	"strings"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// Key builds the index key for a registration: submodelID + "/" +
// observedIDShortPath. This matches the composite-reference format used for
// observable references on the wire (see event.submodelElementRef).
func Key(submodelID, observedPath string) string {
	return submodelID + "/" + observedPath
}

// Index maps observed element paths to the BasicEventElement registrations
// observing them. It is the routing table a BasicEventElementRouter consults
// to decide which observed changes are subscribed to, and by whom.
//
// The index is read-mostly: the routing path looks up every observed change
// (high-frequency) while the change-stream maintenance path rewrites entries
// only when a submodel's BasicEventElements actually change (low-frequency).
// A sync.RWMutex reflects that access pattern. All methods are safe for
// concurrent use.
type Index struct {
	mu sync.RWMutex
	// entries maps Key(submodelID, observedPath) to the registrations
	// observing exactly that path.
	entries map[string][]scanner.DiscoveredEventElement
	// bySubmodel tracks which keys belong to which submodel, so a changed or
	// deleted submodel can drop all of its entries without a full sweep.
	bySubmodel map[string]map[string]struct{}
	// onSubmodelEmptied, when set, is called (outside the lock) for every
	// submodel whose last registration disappeared. See SetOnSubmodelEmptied.
	onSubmodelEmptied func(submodelID string)
}

// NewIndex returns an empty Index.
func NewIndex() *Index {
	return &Index{
		entries:    make(map[string][]scanner.DiscoveredEventElement),
		bySubmodel: make(map[string]map[string]struct{}),
	}
}

// Lookup returns the registrations subscribed to a change at observedPath
// within submodelID, matching in both directions along the path hierarchy:
//
//   - exact and ancestor observers — a BasicEventElement observing "SMC_1"
//     matches a change at "SMC_1.Property_1", and one with an empty observed
//     path (observing the whole submodel) matches every path in it;
//   - descendant observers (#104) — a change reported at container
//     granularity "SMC_1" also matches a BasicEventElement observing
//     "SMC_1.Property_1", because sources emit differential events at
//     top-level idShort granularity and would otherwise never reach deep
//     registrations. This may fire a deep observer when only a sibling child
//     changed — accepted at-least-once semantics; consumers must be
//     idempotent. An empty observedPath matches every registration of the
//     submodel (consistent with LookupSubmodel).
//
// The result is a copy; callers may modify it freely.
func (ix *Index) Lookup(submodelID, observedPath string) []scanner.DiscoveredEventElement {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []scanner.DiscoveredEventElement
	for _, path := range ancestorPaths(observedPath) {
		out = append(out, ix.entries[Key(submodelID, path)]...)
	}
	// Descendant scan: include registrations strictly below observedPath.
	// Ancestry is tested segment-aware via ancestorPaths (a naive string
	// prefix would wrongly match "SMC_1" against "SMC_10.P"); the exact match
	// is already covered by the loop above. Registration counts per submodel
	// are small, so O(keys × depth) under RLock is fine.
	prefix := submodelID + "/"
	for key := range ix.bySubmodel[submodelID] {
		regPath := strings.TrimPrefix(key, prefix)
		if regPath == observedPath {
			continue
		}
		for _, anc := range ancestorPaths(regPath) {
			if anc == observedPath {
				out = append(out, ix.entries[key]...)
				break
			}
		}
	}
	return out
}

// LookupSubmodel returns every registration within submodelID, for changes
// reported at submodel granularity (the only granularity the sources emit
// today, cf. #86). The result is a copy.
func (ix *Index) LookupSubmodel(submodelID string) []scanner.DiscoveredEventElement {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []scanner.DiscoveredEventElement
	for key := range ix.bySubmodel[submodelID] {
		out = append(out, ix.entries[key]...)
	}
	return out
}

// HasSubmodel reports whether at least one registration exists for
// submodelID. The router consults it to decide whether a submodel's elements
// are worth caching for SME expansion (#117).
func (ix *Index) HasSubmodel(submodelID string) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	_, ok := ix.bySubmodel[submodelID]
	return ok
}

// SetOnSubmodelEmptied registers fn to be called whenever a submodel that had
// registrations ends up with none (empty SetSubmodel, RemoveSubmodel, or a
// ReplaceAll no longer containing it). The router uses it to evict the
// submodel's cached snapshot (#117). Set once during wiring, before
// concurrent use; fn is invoked without holding the index lock.
func (ix *Index) SetOnSubmodelEmptied(fn func(submodelID string)) {
	ix.onSubmodelEmptied = fn
}

// Size returns the total number of registrations, for logging and tests.
func (ix *Index) Size() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	n := 0
	for _, elems := range ix.entries {
		n += len(elems)
	}
	return n
}

// ReplaceAll swaps the entire index content with the given registrations,
// typically the result of a startup scan.
func (ix *Index) ReplaceAll(elems []scanner.DiscoveredEventElement) {
	ix.mu.Lock()
	previous := ix.bySubmodel
	ix.entries = make(map[string][]scanner.DiscoveredEventElement)
	ix.bySubmodel = make(map[string]map[string]struct{})
	for _, e := range elems {
		ix.add(e.SubmodelID, e)
	}
	var emptied []string
	for submodelID := range previous {
		if _, ok := ix.bySubmodel[submodelID]; !ok {
			emptied = append(emptied, submodelID)
		}
	}
	ix.mu.Unlock()

	ix.notifyEmptied(emptied...)
}

// SetSubmodel replaces all registrations belonging to submodelID with elems —
// an idempotent full-document upsert, so replaying the same submodel change
// twice converges to the same state. An empty elems removes every
// registration of the submodel (it no longer contains BasicEventElements).
func (ix *Index) SetSubmodel(submodelID string, elems []scanner.DiscoveredEventElement) {
	ix.mu.Lock()
	_, had := ix.bySubmodel[submodelID]
	ix.remove(submodelID)
	for _, e := range elems {
		ix.add(submodelID, e)
	}
	_, has := ix.bySubmodel[submodelID]
	ix.mu.Unlock()

	if had && !has {
		ix.notifyEmptied(submodelID)
	}
}

// RemoveSubmodel drops every registration belonging to submodelID.
func (ix *Index) RemoveSubmodel(submodelID string) {
	ix.mu.Lock()
	_, had := ix.bySubmodel[submodelID]
	ix.remove(submodelID)
	ix.mu.Unlock()

	if had {
		ix.notifyEmptied(submodelID)
	}
}

// notifyEmptied invokes the onSubmodelEmptied callback for each id. Callers
// must not hold ix.mu: the callback reaches into the router's cache lock, and
// invoking it lock-free keeps the two locks independent.
func (ix *Index) notifyEmptied(submodelIDs ...string) {
	if ix.onSubmodelEmptied == nil {
		return
	}
	for _, id := range submodelIDs {
		ix.onSubmodelEmptied(id)
	}
}

// Apply routes a change-stream event into the index:
//
//   - SmCreated/SmUpdated → replace the submodel's registrations with the
//     BasicEventElements found in the event's full submodel document
//   - SmDeleted → remove the submodel's registrations
//   - everything else (SME-level, other entity types) → ignored
func (ix *Index) Apply(ev event.Event) {
	sme, ok := ev.(*event.SubmodelEvent)
	if !ok || sme == nil {
		return
	}

	// The mongo mapping does not populate SubmodelID for SM-level events;
	// the id always comes from the (possibly id-only synthesised) Submodel.
	if sme.Submodel == nil {
		return
	}
	submodelID := sme.Submodel.ID()

	switch sme.Type {
	case event.SmCreated, event.SmUpdated:
		ix.SetSubmodel(submodelID, DiscoverFromSubmodel(sme.Submodel))
	case event.SmDeleted:
		ix.RemoveSubmodel(submodelID)
	}
}

// add inserts one registration under submodelID. Caller must hold mu.
func (ix *Index) add(submodelID string, e scanner.DiscoveredEventElement) {
	key := Key(submodelID, e.ObservedIDShortPath)
	ix.entries[key] = append(ix.entries[key], e)
	keys, ok := ix.bySubmodel[submodelID]
	if !ok {
		keys = make(map[string]struct{})
		ix.bySubmodel[submodelID] = keys
	}
	keys[key] = struct{}{}
}

// remove drops all registrations of submodelID. Caller must hold mu.
func (ix *Index) remove(submodelID string) {
	for key := range ix.bySubmodel[submodelID] {
		delete(ix.entries, key)
	}
	delete(ix.bySubmodel, submodelID)
}

// ancestorPaths returns observedPath and all of its ancestors up to and
// including the empty path (the whole-submodel observer):
//
//   - "A.B.C" yields ["A.B.C", "A.B", "A", ""]
//   - "SML_1[0].P" yields ["SML_1[0].P", "SML_1[0]", "SML_1", ""]
//   - "SML_1[0][1]" yields ["SML_1[0][1]", "SML_1[0]", "SML_1", ""]
//
// For SubmodelElementList references (AASd-128), the [index] notation is
// stripped to produce the parent-list ancestor, so that a BEE observing the
// whole list (path "SML_1") also matches changes to elements within it.
func ancestorPaths(observedPath string) []string {
	if observedPath == "" {
		return []string{""}
	}
	paths := []string{observedPath}
	for {
		i := strings.LastIndex(observedPath, ".")
		if i >= 0 {
			observedPath = observedPath[:i]
			paths = append(paths, observedPath)
		}
		// Strip all [index] suffixes from the current ancestor (nested SMLs).
		for strings.HasSuffix(observedPath, "]") {
			j := strings.LastIndex(observedPath, "[")
			if j < 0 {
				break
			}
			observedPath = observedPath[:j]
			paths = append(paths, observedPath)
		}
		if i < 0 {
			break
		}
	}
	return append(paths, "")
}
