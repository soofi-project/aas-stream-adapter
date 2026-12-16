package route

import (
	"log/slog"
	"sort"
	"strings"
	"sync"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// Key builds the match index's composite key: the identity of the entity
// actually being observed (targetID = ObservedTargetID), plus the idShort
// path within it. Two BEEs in different containing submodels that observe
// the same target land under the same key. This matches the
// composite-reference format used for observable references on the wire
// (see event.submodelElementRef).
func Key(targetID, observedPath string) string {
	return targetID + "/" + observedPath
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
	// entries is the match structure: keyed by Key(e.ObservedTargetID,
	// e.ObservedIDShortPath). Only active, routable-kind registrations
	// (ObservedKind Submodel/SubmodelElement) are present -- see
	// unroutableObservedKind and DiscoveredEventElement.Active.
	entries map[string][]scanner.DiscoveredEventElement
	// byTargetID groups entries' keys by ObservedTargetID, for Lookup's
	// descendant scan and LookupSubmodel.
	byTargetID map[string]map[string]struct{}
	// aasEntries maps an AAS id (ObservedTargetID for AAS-kind registrations)
	// directly to the registrations observing it. AAS-kind never has a path,
	// so no Key()/path-hierarchy matching applies, and no collision with
	// entries/byTargetID's submodel-id keyspace is possible.
	aasEntries map[string][]scanner.DiscoveredEventElement
	// cdEntries maps a ConceptDescription id (ObservedTargetID for
	// ConceptDescription-kind registrations) directly to the registrations
	// observing it. Same reasoning as aasEntries: no path, no collision with
	// entries/byTargetID's or aasEntries' keyspaces.
	cdEntries map[string][]scanner.DiscoveredEventElement
	// byContaining groups the raw discovered elements (routable AND
	// unroutable kinds) by SubmodelID -- the submodel a registration's BEE
	// actually lives in. Used by add/remove bookkeeping, HasSubmodel and
	// Size; this is "did I scan this document", unrelated to matching.
	byContaining map[string][]scanner.DiscoveredEventElement
	// onTargetUnobserved, when set, is called (outside the lock) for every
	// submodel that lost its last observing registration. See
	// SetOnTargetUnobserved.
	onTargetUnobserved func(targetID string)
}

// NewIndex returns an empty Index.
func NewIndex() *Index {
	return &Index{
		entries:      make(map[string][]scanner.DiscoveredEventElement),
		byTargetID:   make(map[string]map[string]struct{}),
		aasEntries:   make(map[string][]scanner.DiscoveredEventElement),
		cdEntries:    make(map[string][]scanner.DiscoveredEventElement),
		byContaining: make(map[string][]scanner.DiscoveredEventElement),
	}
}

// Lookup returns the registrations subscribed to a change at observedPath
// within the entity identified by targetID, in both directions along the path
// hierarchy (LookupChange with descendants set). A change that only touches
// an element's own attributes reaches no descendant observer; the router
// calls LookupChange to tell the two apart.
func (ix *Index) Lookup(targetID, observedPath string) []scanner.DiscoveredEventElement {
	return ix.LookupChange(targetID, observedPath, true)
}

// LookupChange returns the registrations subscribed to a change at
// changePath within the entity identified by targetID (its ObservedTargetID
// -- not necessarily the submodel the observing BEE itself lives in):
//
//   - exact and ancestor observers, always — a BasicEventElement observing
//     "SMC_1" matches a change at "SMC_1.Property_1", and one with an empty
//     observed path (observing the whole submodel) matches every path in it;
//   - descendant observers, only with descendants set — a change at
//     "SMC_1" also matches a BasicEventElement observing
//     "SMC_1.Property_1". The router sets it when the change reaches the
//     elements below changePath: a created or deleted element (its children
//     come and go with it) and an updated atomic element (a list, whose
//     items change inside it, see smdiff.Descends). An updated collection or
//     entity changed only its own attributes, since the sources report a
//     changed child at the child itself, so it matches no descendant.
//
// An empty changePath with descendants set matches every registration of
// the target (consistent with LookupSubmodel); without, only the
// whole-target observers.
//
// The result is a shallow copy of the slice: callers may reorder, append to,
// or truncate it freely, but must not mutate a returned
// scanner.DiscoveredEventElement's pointer fields (ObservedSemanticID,
// ObservableSemanticID) in place — those still alias the index's stored data
// and a mutation would corrupt every other lookup of the same registration.
func (ix *Index) LookupChange(targetID, changePath string, descendants bool) []scanner.DiscoveredEventElement {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []scanner.DiscoveredEventElement
	for _, path := range ancestorPaths(changePath) {
		out = append(out, ix.entries[Key(targetID, path)]...)
	}
	if !descendants {
		return out
	}
	// Descendant scan: include registrations strictly below changePath.
	// Ancestry is tested segment-aware via ancestorPaths (a naive string
	// prefix would wrongly match "SMC_1" against "SMC_10.P"); the exact match
	// is already covered by the loop above. Registration counts per target
	// are small, so O(keys × depth) under RLock is fine.
	prefix := targetID + "/"
	for key := range ix.byTargetID[targetID] {
		regPath := strings.TrimPrefix(key, prefix)
		if regPath == changePath {
			continue
		}
		for _, anc := range ancestorPaths(regPath) {
			if anc == changePath {
				out = append(out, ix.entries[key]...)
				break
			}
		}
	}
	return out
}

// LookupSubmodel returns every registration observing targetID, for changes
// reported at submodel granularity (whole-submodel create, update and
// delete; element changes are reported per changed element, see
// LookupChange).
// The result is a shallow copy of the slice: see Lookup's doc comment
// for what that does and does not let a caller safely mutate.
func (ix *Index) LookupSubmodel(targetID string) []scanner.DiscoveredEventElement {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []scanner.DiscoveredEventElement
	for key := range ix.byTargetID[targetID] {
		out = append(out, ix.entries[key]...)
	}
	return out
}

// LookupAAS returns every registration observing the AssetAdministrationShell
// identified by aasID (ObservedKind == "AssetAdministrationShell"). The
// result is a shallow copy of the slice: see Lookup's doc comment for what
// that does and does not let a caller safely mutate.
func (ix *Index) LookupAAS(aasID string) []scanner.DiscoveredEventElement {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []scanner.DiscoveredEventElement
	out = append(out, ix.aasEntries[aasID]...)
	return out
}

// LookupConceptDescription returns every registration observing the
// ConceptDescription identified by cdID (ObservedKind ==
// "ConceptDescription"). The result is a shallow copy of the slice: see
// Lookup's doc comment for what that does and does not let a caller safely
// mutate.
func (ix *Index) LookupConceptDescription(cdID string) []scanner.DiscoveredEventElement {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	var out []scanner.DiscoveredEventElement
	out = append(out, ix.cdEntries[cdID]...)
	return out
}

// HasSubmodel reports whether at least one registration was discovered in
// submodelID's own document (regardless of what it observes). Only tests use
// it, to check the document bookkeeping: routing and snapshot caching ask
// IsObservedSubmodel instead.
func (ix *Index) HasSubmodel(submodelID string) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	_, ok := ix.byContaining[submodelID]
	return ok
}

// IsObservedSubmodel reports whether at least one registration observes
// targetID at submodel granularity (i.e. LookupSubmodel(targetID) would be
// non-empty), without allocating the copy LookupSubmodel returns. The router
// consults it on the high-frequency unmatched-stream path to decide whether a
// submodel's elements are worth caching for SME expansion — a submodel
// observed only by a BasicEventElement declared *inside a different*
// submodel (cross-submodel observation) still needs caching even though it
// declares no BEE of its own, which is why this checks byTargetID rather than
// HasSubmodel's byContaining.
func (ix *Index) IsObservedSubmodel(targetID string) bool {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	_, ok := ix.byTargetID[targetID]
	return ok
}

// SetOnTargetUnobserved registers fn to be called whenever a submodel that
// was observed at submodel granularity (IsObservedSubmodel) is observed by no
// registration any more, through SetSubmodel, RemoveSubmodel or ReplaceAll.
// The observed submodel is meant, not the one the BasicEventElement lives in:
// with cross-submodel observation they differ, and the router's SME-expansion
// snapshots are kept per observed submodel. A target that an update removes
// and adds back is not reported. The router uses it to evict the submodel's
// cached snapshot. Set once during wiring, before concurrent use; fn is
// invoked without holding the index lock.
func (ix *Index) SetOnTargetUnobserved(fn func(targetID string)) {
	ix.onTargetUnobserved = fn
}

// Size returns the total number of discovered registrations (routable and
// unroutable), for logging and tests.
func (ix *Index) Size() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()

	n := 0
	for _, elems := range ix.byContaining {
		n += len(elems)
	}
	return n
}

// ReplaceAll swaps the entire index content with the given registrations,
// typically the result of a startup scan.
func (ix *Index) ReplaceAll(elems []scanner.DiscoveredEventElement) {
	ix.mu.Lock()
	previous := ix.byTargetID
	ix.entries = make(map[string][]scanner.DiscoveredEventElement)
	ix.byTargetID = make(map[string]map[string]struct{})
	ix.aasEntries = make(map[string][]scanner.DiscoveredEventElement)
	ix.cdEntries = make(map[string][]scanner.DiscoveredEventElement)
	ix.byContaining = make(map[string][]scanner.DiscoveredEventElement)
	for _, e := range elems {
		ix.add(e.SubmodelID, e)
	}
	var unobserved []string
	for targetID := range previous {
		if _, ok := ix.byTargetID[targetID]; !ok {
			unobserved = append(unobserved, targetID)
		}
	}
	sort.Strings(unobserved)
	ix.mu.Unlock()

	ix.notifyUnobserved(unobserved...)
}

// SetSubmodel replaces all registrations belonging to submodelID with elems —
// an idempotent full-document upsert, so replaying the same submodel change
// twice converges to the same state. An empty elems removes every
// registration of the submodel (it no longer contains BasicEventElements).
func (ix *Index) SetSubmodel(submodelID string, elems []scanner.DiscoveredEventElement) {
	ix.mu.Lock()
	observed := ix.observedBy(submodelID)
	ix.remove(submodelID)
	for _, e := range elems {
		ix.add(submodelID, e)
	}
	unobserved := ix.stillUnobserved(observed)
	ix.mu.Unlock()

	ix.notifyUnobserved(unobserved...)
}

// RemoveSubmodel drops every registration belonging to submodelID.
func (ix *Index) RemoveSubmodel(submodelID string) {
	ix.mu.Lock()
	observed := ix.observedBy(submodelID)
	ix.remove(submodelID)
	unobserved := ix.stillUnobserved(observed)
	ix.mu.Unlock()

	ix.notifyUnobserved(unobserved...)
}

// observedBy returns the targets of containingSubmodelID's registrations that
// are currently observed (in byTargetID), each once: the candidates an update
// of that document can leave unobserved. Caller must hold mu.
func (ix *Index) observedBy(containingSubmodelID string) map[string]struct{} {
	targets := map[string]struct{}{}
	for _, e := range ix.byContaining[containingSubmodelID] {
		if _, ok := ix.byTargetID[e.ObservedTargetID]; ok {
			targets[e.ObservedTargetID] = struct{}{}
		}
	}
	return targets
}

// stillUnobserved returns the candidates no registration observes any more.
// Caller must hold mu.
func (ix *Index) stillUnobserved(candidates map[string]struct{}) []string {
	var out []string
	for targetID := range candidates {
		if _, ok := ix.byTargetID[targetID]; !ok {
			out = append(out, targetID)
		}
	}
	sort.Strings(out)
	return out
}

// notifyUnobserved invokes the onTargetUnobserved callback for each id.
// Callers must not hold ix.mu: the callback reaches into the router's cache
// lock, and invoking it lock-free keeps the two locks independent.
func (ix *Index) notifyUnobserved(targetIDs ...string) {
	if ix.onTargetUnobserved == nil {
		return
	}
	for _, id := range targetIDs {
		ix.onTargetUnobserved(id)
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
	// Both current sources always synthesize at least an id-only Submodel, so
	// this is a defensive log for a latent gap rather than an expected path:
	// silently dropping it here — especially for SmDeleted — would leak the
	// submodel's registrations in the index forever with no
	// diagnostic.
	if sme.Submodel == nil {
		slog.Default().Warn("route: dropping submodel event without a submodel document, cannot index",
			"change_type", sme.ChangeType())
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

// filedUnderObservedSubmodel reports whether the index files e under the
// submodel it observes (entries/byTargetID[e.ObservedTargetID]), so that
// Lookup and LookupSubmodel return it for that submodel's events: e is active
// and its ObservedKind is routable (not "", AssetAdministrationShell or
// ConceptDescription; the extractors produce Submodel or SubmodelElement
// otherwise). add and remove follow this rule. The router's
// registration-gap check (declaresMissedRegistration) uses it too, so it
// expects exactly the registrations the index would hold.
func filedUnderObservedSubmodel(e scanner.DiscoveredEventElement) bool {
	return e.Active() && !unroutableObservedKind(e.ObservedKind)
}

// add records e as discovered from containingSubmodelID (the submodel the
// BEE itself lives in). It always tracks e for document-level bookkeeping;
// it only makes e matchable when its ObservedKind is routable: AAS-kind
// registrations land in aasEntries (matched via LookupAAS),
// ConceptDescription-kind registrations land in cdEntries (matched via
// LookupConceptDescription), submodel kinds land in entries/byTargetID,
// everything else stays bookkeeping-only. An inactive registration
// (direction=input or state=off, see DiscoveredEventElement.Active) is also
// bookkeeping-only: no lookup returns it, so no router emits for it. A state
// toggle takes effect through the submodel's next re-extraction. Caller must
// hold mu.
func (ix *Index) add(containingSubmodelID string, e scanner.DiscoveredEventElement) {
	ix.byContaining[containingSubmodelID] = append(ix.byContaining[containingSubmodelID], e)
	switch {
	case !e.Active():
		return
	case e.ObservedKind == "AssetAdministrationShell":
		ix.aasEntries[e.ObservedTargetID] = append(ix.aasEntries[e.ObservedTargetID], e)
	case e.ObservedKind == "ConceptDescription":
		ix.cdEntries[e.ObservedTargetID] = append(ix.cdEntries[e.ObservedTargetID], e)
	case filedUnderObservedSubmodel(e):
		key := Key(e.ObservedTargetID, e.ObservedIDShortPath)
		ix.entries[key] = append(ix.entries[key], e)
		keys, ok := ix.byTargetID[e.ObservedTargetID]
		if !ok {
			keys = make(map[string]struct{})
			ix.byTargetID[e.ObservedTargetID] = keys
		}
		keys[key] = struct{}{}
	}
}

// remove drops every entry contributed by containingSubmodelID -- filtering
// entries[key] rather than deleting it outright, since another submodel's
// registration may share the same (ObservedTargetID, ObservedIDShortPath)
// key (same for aasEntries[ObservedTargetID] and cdEntries[ObservedTargetID],
// where several submodels may observe the same AAS or ConceptDescription).
// Caller must hold mu.
func (ix *Index) remove(containingSubmodelID string) {
	for _, e := range ix.byContaining[containingSubmodelID] {
		switch {
		case !e.Active():
			continue // never made matchable by add
		case e.ObservedKind == "AssetAdministrationShell":
			filtered := ix.aasEntries[e.ObservedTargetID][:0]
			for _, existing := range ix.aasEntries[e.ObservedTargetID] {
				if existing.SubmodelID != containingSubmodelID {
					filtered = append(filtered, existing)
				}
			}
			if len(filtered) == 0 {
				delete(ix.aasEntries, e.ObservedTargetID)
			} else {
				ix.aasEntries[e.ObservedTargetID] = filtered
			}
		case e.ObservedKind == "ConceptDescription":
			filtered := ix.cdEntries[e.ObservedTargetID][:0]
			for _, existing := range ix.cdEntries[e.ObservedTargetID] {
				if existing.SubmodelID != containingSubmodelID {
					filtered = append(filtered, existing)
				}
			}
			if len(filtered) == 0 {
				delete(ix.cdEntries, e.ObservedTargetID)
			} else {
				ix.cdEntries[e.ObservedTargetID] = filtered
			}
		case filedUnderObservedSubmodel(e):
			key := Key(e.ObservedTargetID, e.ObservedIDShortPath)
			filtered := ix.entries[key][:0]
			for _, existing := range ix.entries[key] {
				if existing.SubmodelID != containingSubmodelID {
					filtered = append(filtered, existing)
				}
			}
			if len(filtered) == 0 {
				delete(ix.entries, key)
				delete(ix.byTargetID[e.ObservedTargetID], key)
				if len(ix.byTargetID[e.ObservedTargetID]) == 0 {
					delete(ix.byTargetID, e.ObservedTargetID)
				}
			} else {
				ix.entries[key] = filtered
			}
		}
	}
	delete(ix.byContaining, containingSubmodelID)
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
