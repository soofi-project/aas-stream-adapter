package submodel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// diffEvents compares the pre-image and post-image of a submodel and expands
// the change into differential events:
//
//   - element only in post          → SmeCreated
//   - element only in pre           → SmeDeleted
//   - element in both, JSON differs → SmeUpdated
//   - non-element parts differ      → one trailing SmUpdated
//
// Elements are keyed by their top-level idShort (the same granularity as the
// bridge router's snapshot-based expansion). Within each category events
// are ordered by idShort so the expansion is deterministic; deletions come
// first, then creations, then updates, so a rename (delete+create) never
// leaves a consumer observing two elements under the old and new idShort in
// the wrong order relative to the pre/post images.
//
// The error return signals that expansion is not possible (an element without
// an idShort, or an element the SDK cannot serialise); the caller falls back
// to a whole-entity SmUpdated. A nil slice with nil error means the write was
// a true no-op (pre == post at the SDK-visible level); the caller emits
// nothing — see tryDiff in mapping.go.
//
// With attachPostImage set, every element event also carries post, the
// submodel as this commit left it: the bridge's observable perspective
// extracts an observed ancestor (usually the whole submodel) from it, so the
// observable's state is that of exactly this commit. The delete carries it
// too, since the container still exists after one of its children is gone.
// The payload of an element event is built from Element alone, so the change
// perspective's wire output does not depend on the flag.
func diffEvents(pre, post aastypes.ISubmodel, ts time.Time, attachPostImage bool) ([]event.Event, error) {
	preElems, err := elementSnapshot(pre)
	if err != nil {
		return nil, fmt.Errorf("pre-image: %w", err)
	}
	postElems, err := elementSnapshot(post)
	if err != nil {
		return nil, fmt.Errorf("post-image: %w", err)
	}

	submodelID := post.ID()

	var deleted, created, updated []string
	for id := range preElems {
		if _, ok := postElems[id]; !ok {
			deleted = append(deleted, id)
		}
	}
	for id, postJSON := range postElems {
		preJSON, ok := preElems[id]
		switch {
		case !ok:
			created = append(created, id)
		case !bytes.Equal(preJSON, postJSON):
			updated = append(updated, id)
		}
	}
	sort.Strings(deleted)
	sort.Strings(created)
	sort.Strings(updated)

	// postImage is what every element event carries as Submodel: nil unless
	// the observable perspective asked for it.
	var postImage aastypes.ISubmodel
	if attachPostImage {
		postImage = post
	}

	var events []event.Event
	for _, id := range deleted {
		events = append(events, &event.SubmodelEvent{
			Type:               event.SmeDeleted,
			SubmodelID:         submodelID,
			ElementIDShortPath: id,
			// The pre-image types the deleted element's reference key and
			// supplies its semanticId; it never becomes payload.
			PriorElement: findElement(pre, id),
			Submodel:     postImage,
			Timestamp:    ts,
		})
	}
	for _, id := range created {
		events = append(events, &event.SubmodelEvent{
			Type:               event.SmeCreated,
			SubmodelID:         submodelID,
			ElementIDShortPath: id,
			Element:            findElement(post, id),
			Submodel:           postImage,
			Timestamp:          ts,
		})
	}
	for _, id := range updated {
		events = append(events, &event.SubmodelEvent{
			Type:               event.SmeUpdated,
			SubmodelID:         submodelID,
			ElementIDShortPath: id,
			Element:            findElement(post, id),
			Submodel:           postImage,
			Timestamp:          ts,
		})
	}

	restChanged, err := nonElementPartsDiffer(pre, post)
	if err != nil {
		return nil, err
	}
	if restChanged {
		events = append(events, &event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  post,
			Timestamp: ts,
		})
	}
	return events, nil
}

// elementSnapshot serialises the top-level SubmodelElements of sm to JSON,
// keyed by idShort. An element without an idShort makes element-granular
// diffing ambiguous, so it is surfaced as an error (the caller falls back to
// whole-entity events).
func elementSnapshot(sm aastypes.ISubmodel) (map[string][]byte, error) {
	elems := sm.SubmodelElements()
	snap := make(map[string][]byte, len(elems))
	for _, el := range elems {
		if el == nil {
			continue
		}
		id := el.IDShort()
		if id == nil || *id == "" {
			return nil, fmt.Errorf("submodel %s: element without idShort", sm.ID())
		}
		if _, dup := snap[*id]; dup {
			// Spec-illegal but possible in stored data; keying by idShort
			// would silently drop one of the duplicates, so fall back.
			return nil, fmt.Errorf("submodel %s: duplicate element idShort %q", sm.ID(), *id)
		}
		m, err := jsonization.ToJsonable(el)
		if err != nil {
			return nil, fmt.Errorf("jsonize element %s: %w", *id, err)
		}
		data, err := json.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("marshal element %s: %w", *id, err)
		}
		snap[*id] = data
	}
	return snap, nil
}

// findElement returns the top-level element of sm with the given idShort, or
// nil when absent.
func findElement(sm aastypes.ISubmodel, idShort string) aastypes.ISubmodelElement {
	for _, el := range sm.SubmodelElements() {
		if el == nil {
			continue
		}
		if s := el.IDShort(); s != nil && *s == idShort {
			return el
		}
	}
	return nil
}

// nonElementPartsDiffer reports whether pre and post differ outside their
// submodelElements (idShort, displayName, qualifiers, ...). Comparison is on
// the SDK's JSON form with the submodelElements key removed.
func nonElementPartsDiffer(pre, post aastypes.ISubmodel) (bool, error) {
	preJSON, err := nonElementJSON(pre)
	if err != nil {
		return false, fmt.Errorf("pre-image: %w", err)
	}
	postJSON, err := nonElementJSON(post)
	if err != nil {
		return false, fmt.Errorf("post-image: %w", err)
	}
	return !bytes.Equal(preJSON, postJSON), nil
}

func nonElementJSON(sm aastypes.ISubmodel) ([]byte, error) {
	m, err := jsonization.ToJsonable(sm)
	if err != nil {
		return nil, fmt.Errorf("jsonize submodel %s: %w", sm.ID(), err)
	}
	delete(m, "submodelElements")
	return json.Marshal(m)
}
