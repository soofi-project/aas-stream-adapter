package submodel

import (
	"fmt"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/smdiff"
)

// diffEvents compares the pre-image and post-image of a submodel and expands
// the change into differential events:
//
//   - element only in post          → SmeCreated
//   - element only in pre           → SmeDeleted
//   - element in both, JSON differs → SmeUpdated
//   - non-element parts differ      → one trailing SmUpdated
//
// Elements are keyed by their idShort path, at the granularity smdiff
// defines (the same as the bridge router's snapshot-based expansion): a
// changed leaf at its own path, a created or deleted container once, a list
// as a whole. Within each category events are ordered by path so the
// expansion is deterministic; deletions come first, then creations, then
// updates, so a rename or type change (delete+create) never leaves a
// consumer observing two elements under the old and new path in the wrong
// order relative to the pre/post images.
//
// Every element event carries the key types of its ancestors
// (AncestorKeyTypes), from the image the element is in: the pre-image for a
// delete, the post-image otherwise.
//
// The comparison itself is smdiff's, shared with the bridge's SME expansion.
//
// The error return signals that expansion is not possible (a nil element, an
// element without an idShort, a duplicate idShort, or an element the SDK
// cannot serialise: see smdiff.Take); the caller falls back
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
	preSnap, err := smdiff.Take(pre)
	if err != nil {
		return nil, fmt.Errorf("pre-image: %w", err)
	}
	postSnap, err := smdiff.Take(post)
	if err != nil {
		return nil, fmt.Errorf("post-image: %w", err)
	}
	changes := smdiff.Compare(preSnap, postSnap)

	submodelID := post.ID()

	// postImage is what every element event carries as Submodel: nil unless
	// the observable perspective asked for it.
	var postImage aastypes.ISubmodel
	if attachPostImage {
		postImage = post
	}

	var events []event.Event
	for _, id := range changes.Deleted {
		events = append(events, &event.SubmodelEvent{
			Type:               event.SmeDeleted,
			SubmodelID:         submodelID,
			ElementIDShortPath: id,
			// The pre-image types the deleted element's reference key and
			// supplies its semanticId; it never becomes payload.
			PriorElement:     findElement(pre, id),
			AncestorKeyTypes: smdiff.AncestorKeyTypes(pre, id),
			Submodel:         postImage,
			Timestamp:        ts,
		})
	}
	for _, id := range changes.Created {
		events = append(events, &event.SubmodelEvent{
			Type:               event.SmeCreated,
			SubmodelID:         submodelID,
			ElementIDShortPath: id,
			Element:            findElement(post, id),
			AncestorKeyTypes:   smdiff.AncestorKeyTypes(post, id),
			Submodel:           postImage,
			Timestamp:          ts,
		})
	}
	for _, id := range changes.Updated {
		events = append(events, &event.SubmodelEvent{
			Type:               event.SmeUpdated,
			SubmodelID:         submodelID,
			ElementIDShortPath: id,
			Element:            findElement(post, id),
			AncestorKeyTypes:   smdiff.AncestorKeyTypes(post, id),
			Submodel:           postImage,
			Timestamp:          ts,
		})
	}

	if changes.RestChanged {
		events = append(events, &event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  post,
			Timestamp: ts,
		})
	}
	return events, nil
}

// findElement returns the element of sm at the idShort path, or nil when
// absent.
func findElement(sm aastypes.ISubmodel, path string) aastypes.ISubmodelElement {
	return smdiff.FindElement(sm, path)
}
