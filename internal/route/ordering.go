package route

import (
	"sort"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// Hierarchical lifecycle ordering for fan-out events (#116, SPEC
// "Event-Reihenfolge"): when one DB event fans out into multiple delivered
// events, they are emitted so a consumer never sees a child event for a
// container it does not know yet:
//
//   - across change types: deleted → created → updated (consistent with the
//     MongoDB pre-image diff expansion, #86)
//   - created/updated: parent before child (path depth ascending)
//   - deleted: child before parent (path depth descending)
//   - tie-break at equal depth: lexicographic by path, then by the matching
//     registration's observed path (same depth rule — orders a parent BEE's
//     copy of an identical change-mode event against a child BEE's copy),
//     then by destination
//
// Cross-topic caveat: this is an emission-order guarantee only. It carries
// through to consumers only while the involved BasicEventElements publish to
// the same topic (and partition/broker). Parent and child BEEs declaring
// different messageTopics get no cross-topic ordering from any broker —
// documented limit, not a bug.

// routedEvent is a mirror.RoutedEvent plus the ordering key it is emitted
// under. path is the delivered event's hierarchy position (the change path in
// change mode, the registered observable's path in observable mode);
// observedPath is the matching registration's observed path, used as a
// tie-break so a parent BEE's copy of an identical event precedes a child
// BEE's copy in change mode.
type routedEvent struct {
	mirror.RoutedEvent
	kind         changeKind
	path         string
	observedPath string
	// depth / observedDepth are the segment counts of path / observedPath,
	// precomputed by newRoutedEvent so the sort comparator does not re-split
	// paths O(n log n) times on the hot routing path.
	depth         int
	observedDepth int
}

// newRoutedEvent assembles a routedEvent with its precomputed ordering key.
func newRoutedEvent(ev mirror.RoutedEvent, kind changeKind, path, observedPath string) routedEvent {
	return routedEvent{
		RoutedEvent:   ev,
		kind:          kind,
		path:          path,
		observedPath:  observedPath,
		depth:         pathDepth(path),
		observedDepth: pathDepth(observedPath),
	}
}

// kindRank orders change types deleted → created → updated.
func kindRank(k changeKind) int {
	switch k {
	case kindDeleted:
		return 0
	case kindCreated:
		return 1
	default:
		return 2
	}
}

// pathDepth counts AASd-128 path segments; the empty (submodel-level) path
// has depth 0 and is the parent of everything.
func pathDepth(p string) int {
	return len(splitPathSegments(p))
}

// sortRoutedEvents sorts evs into hierarchical lifecycle order (see the
// package comment above).
func sortRoutedEvents(evs []routedEvent) {
	sort.SliceStable(evs, func(i, j int) bool {
		a, b := evs[i], evs[j]
		if ra, rb := kindRank(a.kind), kindRank(b.kind); ra != rb {
			return ra < rb
		}
		deleted := a.kind == kindDeleted
		if a.depth != b.depth {
			if deleted {
				return a.depth > b.depth
			}
			return a.depth < b.depth
		}
		if a.path != b.path {
			return a.path < b.path
		}
		if da, db := a.observedDepth, b.observedDepth; da != db {
			if deleted {
				return da > db
			}
			return da < db
		}
		if a.observedPath != b.observedPath {
			return a.observedPath < b.observedPath
		}
		if a.Topic != b.Topic {
			return a.Topic < b.Topic
		}
		return a.BrokerRef < b.BrokerRef
	})
}

// finishRouted sorts the fan-out of one DB event and strips the ordering
// keys. Returns nil for an empty fan-out.
func finishRouted(evs []routedEvent) []mirror.RoutedEvent {
	if len(evs) == 0 {
		return nil
	}
	sortRoutedEvents(evs)
	out := make([]mirror.RoutedEvent, len(evs))
	for i, e := range evs {
		out[i] = e.RoutedEvent
	}
	return out
}
