package route

import (
	"sync"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// observedCacheKey identifies one observed target within the ObservedCache:
// the resolved kind/target of a registration's observed reference plus the
// idShort path within it (empty for a whole-submodel/whole-target
// observation).
type observedCacheKey struct{ kind, targetID, path string }

// observedState holds the observed cache's materialized document for one
// key. Exactly one field is populated, discriminated by path == "" at the
// call site: a Submodel-kind (or whole-target) observation stores the whole
// document in submodel, a SubmodelElement-kind observation stores the
// resolved subtree in element.
type observedState struct {
	submodel aastypes.ISubmodel
	element  aastypes.ISubmodelElement
}

// ObservedCache materializes the current state of every registered
// observable from the Maintainer's whole-document change stream, so
// translateObservable's relChangeBelow case can hand a self-contained payload
// to a whole-submodel (or deep-path) observer instead of just the changed
// child. It is fed exclusively by Maintainer.applyCache, in the same
// scan-then-stream sequence that keeps Index current -- but the Maintainer's
// stream and the Pipeline's own stream are independent, unsynchronized
// consumers of the same underlying change feed, so a Cache read is not
// automatically as fresh as the commit being routed. BasicEventElementRouter
// closes that gap itself: when Cache is set and Perspective is
// PerspectiveObservable, Await also gates SME-level events on Barrier having
// applied the same commit (router.go), not just SmCreated/SmUpdated.
//
// A nil *ObservedCache is a valid, always-missing cache (Get on a nil
// receiver returns false) -- the same "nil disables it" convention as
// MaintainerConfig.Applied/Routed.
type ObservedCache struct {
	mu      sync.RWMutex
	entries map[observedCacheKey]*observedState
}

// NewObservedCache returns an empty ObservedCache.
func NewObservedCache() *ObservedCache {
	return &ObservedCache{entries: make(map[observedCacheKey]*observedState)}
}

// Get returns the cached state for (kind, targetID, path), if any. Safe to
// call on a nil *ObservedCache (always misses).
func (c *ObservedCache) Get(kind, targetID, path string) (*observedState, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	state, ok := c.entries[observedCacheKey{kind: kind, targetID: targetID, path: path}]
	return state, ok
}

// RefreshSubmodel replaces the cache entries fed by submodelID's whole
// document with the state derived from sm, for exactly the registrations in
// regs (the caller passes Index.LookupSubmodel(submodelID), called after
// Index.Apply so newly-discovered registrations are already indexed). Entries
// previously populated from submodelID that are no longer in regs are
// pruned -- this is the only eviction path for a registration that stops
// observing submodelID or whose containing BEE was removed; SmDeleted uses
// RemoveTarget instead.
//
// Entries are replaced by pointer swap, never mutated in place: a reader
// (pipeline goroutine) may be holding a *observedState returned by an earlier
// Get while this call runs on the Maintainer goroutine.
func (c *ObservedCache) RefreshSubmodel(submodelID string, sm aastypes.ISubmodel, regs []scanner.DiscoveredEventElement) {
	if c == nil {
		return
	}

	var elems []aastypes.ISubmodelElement
	if sm != nil {
		elems = sm.SubmodelElements()
	}

	want := make(map[observedCacheKey]*observedState, len(regs))
	for _, reg := range regs {
		key := observedCacheKey{kind: reg.ObservedKind, targetID: reg.ObservedTargetID, path: reg.ObservedIDShortPath}
		if _, ok := want[key]; ok {
			continue
		}
		if reg.ObservedIDShortPath == "" {
			want[key] = &observedState{submodel: sm}
			continue
		}
		want[key] = &observedState{element: findElementAtPath(elems, reg.ObservedIDShortPath)}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.entries {
		if key.targetID != submodelID {
			continue
		}
		if _, keep := want[key]; !keep {
			delete(c.entries, key)
		}
	}
	for key, state := range want {
		c.entries[key] = state
	}
}

// RemoveTarget drops every entry keyed by targetID == submodelID, for a
// SmDeleted event -- the observed target is gone, so no fallback document
// remains for its observers.
func (c *ObservedCache) RemoveTarget(submodelID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.entries {
		if key.targetID == submodelID {
			delete(c.entries, key)
		}
	}
}
