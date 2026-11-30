package cdc

import (
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// ChangeItems turns the events one change-stream event mapped to into the
// stream items a source hands to the pipeline. resumeToken is the change's
// own resume token, prevToken the one of the change before it (or the start
// position), commitID the change's commit identifier.
//
// A change that maps to no event yields one checkpoint-only item, so the
// durable checkpoint advances even when there is nothing to publish.
//
// The pipeline stores the checkpoint after every item, so only the last item
// of a multi-event expansion may carry this change's resume token: if every
// item carried it, a crash between two items would resume past the change
// and drop the remaining events. Non-final items carry prevToken instead, so
// a crash mid-expansion re-emits the whole change on resume (at-least-once).
//
// Without a multi-document transaction one change is one commit, so every
// item but the last has MoreInCommit set. Events of one transaction share a
// clusterTime but arrive as separate changes, and their commit boundary is
// not tracked: each change is treated as its own commit.
//
// changesRegistrations is stamped on every item of the change
// (mirror.StreamItem.ChangesRegistrations), so the route barrier holds all of
// the commit's element events, not only the one carrying the
// BasicEventElement.
func ChangeItems(events []event.Event, resumeToken, prevToken mirror.Checkpoint, commitID string, changesRegistrations bool) []mirror.StreamItem {
	if len(events) == 0 {
		return []mirror.StreamItem{{Checkpoint: resumeToken, CheckpointOnly: true, CommitID: commitID}}
	}
	items := make([]mirror.StreamItem, len(events))
	for i, ev := range events {
		last := i == len(events)-1
		cp := prevToken
		if last {
			cp = resumeToken
		}
		items[i] = mirror.StreamItem{Event: ev, Checkpoint: cp, CommitID: commitID, MoreInCommit: !last, ChangesRegistrations: changesRegistrations}
	}
	return items
}
