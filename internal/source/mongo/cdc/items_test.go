package cdc

import (
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

func smeUpdated(path string) event.Event {
	return &event.SubmodelEvent{Type: event.SmeUpdated, SubmodelID: "urn:sm:1", ElementIDShortPath: path, Submodel: aastypes.NewSubmodel("urn:sm:1")}
}

// A change expanded into several events is one commit: every item but the
// last has MoreInCommit, and only the last carries the change's own resume
// token.
func TestChangeItemsMarksExpansionAsOneCommit(t *testing.T) {
	events := []event.Event{smeUpdated("A"), smeUpdated("B"), smeUpdated("C")}
	items := ChangeItems(events, mirror.Checkpoint("tok-2"), mirror.Checkpoint("tok-1"), "7_1", false)

	if len(items) != 3 {
		t.Fatalf("got %d items, want 3", len(items))
	}
	wantMore := []bool{true, true, false}
	wantCP := []string{"tok-1", "tok-1", "tok-2"}
	for i, it := range items {
		if it.Event != events[i] {
			t.Errorf("item %d carries the wrong event", i)
		}
		if it.MoreInCommit != wantMore[i] {
			t.Errorf("item %d MoreInCommit = %v, want %v", i, it.MoreInCommit, wantMore[i])
		}
		if string(it.Checkpoint) != wantCP[i] {
			t.Errorf("item %d checkpoint = %q, want %q", i, it.Checkpoint, wantCP[i])
		}
		if it.CommitID != "7_1" || it.CheckpointOnly {
			t.Errorf("item %d = %+v, want CommitID 7_1 and not checkpoint-only", i, it)
		}
	}
}

// A single event ends its commit.
func TestChangeItemsSingleEventEndsCommit(t *testing.T) {
	items := ChangeItems([]event.Event{smeUpdated("A")}, mirror.Checkpoint("tok-2"), mirror.Checkpoint("tok-1"), "7_1", false)
	if len(items) != 1 || items[0].MoreInCommit || string(items[0].Checkpoint) != "tok-2" {
		t.Fatalf("items = %+v, want one item ending the commit at tok-2", items)
	}
}

// A change without events still advances the checkpoint and ends its commit,
// so a waiter on the commit is released.
func TestChangeItemsWithoutEventsIsCheckpointOnly(t *testing.T) {
	items := ChangeItems(nil, mirror.Checkpoint("tok-2"), mirror.Checkpoint("tok-1"), "7_1", false)
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	it := items[0]
	if !it.CheckpointOnly || it.MoreInCommit || string(it.Checkpoint) != "tok-2" || it.CommitID != "7_1" {
		t.Fatalf("item = %+v, want a checkpoint-only item at tok-2 ending commit 7_1", it)
	}
}
