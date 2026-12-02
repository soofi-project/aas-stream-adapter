package aas

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// deriveErr is derive with the errors returned, and with the deriver
// configured by cfg.
func deriveErr(pre, post *fakeState, cfg func(*Deriver), changes ...cdc.Change) ([]*event.AasEvent, error) {
	d := NewDeriver(slog.Default())
	if cfg != nil {
		cfg(d)
	}
	d.reader = func(q pgq.Querier) stateReader {
		if q.(tagged).post {
			return post
		}
		return pre
	}
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{}, CommitTime: time.Unix(1, 0)}
	for _, c := range changes {
		tg.Tables[c.Table] = true
	}
	dv, err := d.Resolve(context.Background(), tagged{}, tg)
	if err != nil {
		return nil, err
	}
	evs, err := dv.Derive(context.Background(), tagged{post: true})
	if err != nil {
		return nil, err
	}
	out := make([]*event.AasEvent, len(evs))
	for i, e := range evs {
		out[i] = e.(*event.AasEvent)
	}
	return out, nil
}

// withNull marks column as NULL in a change's tuple, as pgoutput sends it.
func withNull(c cdc.Change, column string) cdc.Change {
	if c.States == nil {
		c.States = map[string]cdc.ColumnState{}
	}
	c.States[column] = cdc.ColumnNull
	return c
}

// shellState is a state in which shell urn:a has surrogate 1, a
// specificAssetId 5 with a supplementalSemanticId 8, and a submodel reference
// 9, all of urn:a.
func shellState() *fakeState {
	s := newState()
	s.bySurrogate["1"] = "urn:a"
	s.shells["urn:a"] = true
	s.row("specific_asset_id", "5", "1").
		row("specific_asset_id_supplemental_semantic_id_reference", "8", "5").
		row("aas_submodel_reference", "9", "1")
	return s
}

// F37: a REST write can change any of these tables without the aas row, and
// each change is an AasUpdated of its shell. Updates carry the parent column,
// deletes under the default replica identity only the primary key.
func TestEverySideTableYieldsAnUpdate(t *testing.T) {
	cases := map[string]cdc.Change{
		"thumbnail":            ch("thumbnail_file_element", cdc.Update, "id", "1"),
		"specificAssetId":      ch("specific_asset_id", cdc.Update, "id", "5", "asset_information_id", "1"),
		"specificAssetId del":  withNull(ch("specific_asset_id", cdc.Delete, "id", "5"), "asset_information_id"),
		"semanticId":           ch("specific_asset_id_payload", cdc.Update, "specific_asset_id", "5"),
		"externalSubjectId":    ch("specific_asset_id_external_subject_id_reference", cdc.Update, "id", "5"),
		"external key":         ch("specific_asset_id_external_subject_id_reference_key", cdc.Update, "id", "2", "reference_id", "5"),
		"external payload":     ch("specific_asset_id_external_subject_id_reference_payload", cdc.Update, "id", "3", "reference_id", "5"),
		"supplemental":         ch("specific_asset_id_supplemental_semantic_id_reference", cdc.Update, "id", "8", "specific_asset_id_id", "5"),
		"supplemental del":     withNull(ch("specific_asset_id_supplemental_semantic_id_reference", cdc.Delete, "id", "8"), "specific_asset_id_id"),
		"supplemental key":     ch("specific_asset_id_supplemental_semantic_id_reference_key", cdc.Update, "id", "4", "reference_id", "8"),
		"supplemental payload": ch("specific_asset_id_supplemental_semantic_id_reference_payload", cdc.Update, "id", "6", "reference_id", "8"),
		"reference payload":    ch("aas_submodel_reference_payload", cdc.Update, "id", "7", "reference_id", "9"),
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			pre := shellState()
			// The deleted rows' children are deleted too; their keys stay
			// resolvable from the state before the commit only.
			pre.row("specific_asset_id_external_subject_id_reference_key", "2", "5").
				row("specific_asset_id_external_subject_id_reference_payload", "3", "5").
				row("specific_asset_id_supplemental_semantic_id_reference_key", "4", "8").
				row("specific_asset_id_supplemental_semantic_id_reference_payload", "6", "8").
				row("aas_submodel_reference_payload", "7", "9")
			evs, err := deriveErr(pre, shellState(), nil, c)
			if err != nil {
				t.Fatal(err)
			}
			if len(evs) != 1 || evs[0].Type != event.AasUpdated || evs[0].AAS.ID() != "urn:a" {
				t.Fatalf("events %+v, want one AasUpdated of urn:a", evs)
			}
		})
	}
}

// Rows the commit inserts together with their parents resolve through the
// commit's own tuples, after the commit as well as before.
func TestNewSideRowsResolveThroughTheCommitsTuples(t *testing.T) {
	post := shellState()
	evs, err := deriveErr(newState(), post, nil,
		ch("specific_asset_id", cdc.Insert, "id", "20", "asset_information_id", "1"),
		ch("specific_asset_id_supplemental_semantic_id_reference", cdc.Insert, "id", "21", "specific_asset_id_id", "20"),
		ch("specific_asset_id_supplemental_semantic_id_reference_key", cdc.Insert, "id", "22", "reference_id", "21"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].AAS.ID() != "urn:a" {
		t.Fatalf("events %+v, want one AasUpdated of urn:a", evs)
	}
}

// specific_asset_id rows of the AAS registry and the discovery service share
// the table with the shells' rows and have no asset_information_id. They are
// not a shell's, in any state, and must neither yield an event nor stop the
// engine.
func TestRegistrySpecificAssetIDsAreIgnored(t *testing.T) {
	registry := func() *fakeState { return newState().row("specific_asset_id", "40", "") }
	cases := map[string]struct {
		pre, post *fakeState
		change    cdc.Change
	}{
		"insert": {newState(), registry(),
			withNull(ch("specific_asset_id", cdc.Insert, "id", "40", "descriptor_id", "3"), "asset_information_id")},
		"update": {registry(), registry(),
			withNull(ch("specific_asset_id", cdc.Update, "id", "40", "descriptor_id", "3"), "asset_information_id")},
		"delete": {registry(), newState(), withNull(ch("specific_asset_id", cdc.Delete, "id", "40"), "asset_information_id")},
		"key of its externalSubjectId": {registry(), registry(),
			ch("specific_asset_id_external_subject_id_reference_key", cdc.Update, "id", "41", "reference_id", "40")},
		"payload, inserted with it": {newState(), registry(),
			ch("specific_asset_id_payload", cdc.Insert, "specific_asset_id", "40")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			evs, err := deriveErr(tc.pre, tc.post, nil, tc.change)
			if err != nil || len(evs) != 0 {
				t.Fatalf("events %+v, err %v; want none", evs, err)
			}
		})
	}
}

// A registry row deleted together with its externalSubjectId and
// supplementalSemanticIds: every child ends at the row's NULL
// asset_information_id in the state before the commit.
func TestRegistryRowDeletedWithItsChildren(t *testing.T) {
	pre := newState().row("specific_asset_id", "40", "").
		row("specific_asset_id_external_subject_id_reference_key", "41", "40").
		row("specific_asset_id_supplemental_semantic_id_reference", "42", "40").
		row("specific_asset_id_supplemental_semantic_id_reference_key", "43", "42")
	evs, err := deriveErr(pre, newState(), nil,
		withNull(ch("specific_asset_id", cdc.Delete, "id", "40"), "asset_information_id"),
		ch("specific_asset_id_external_subject_id_reference", cdc.Delete, "id", "40"),
		withNull(ch("specific_asset_id_external_subject_id_reference_key", cdc.Delete, "id", "41"), "reference_id"),
		withNull(ch("specific_asset_id_supplemental_semantic_id_reference", cdc.Delete, "id", "42"), "specific_asset_id_id"),
		withNull(ch("specific_asset_id_supplemental_semantic_id_reference_key", cdc.Delete, "id", "43"), "reference_id"),
	)
	if err != nil || len(evs) != 0 {
		t.Fatalf("events %+v, err %v; want none", evs, err)
	}
}

// Under SOURCE_CONTENT_READ=live a registry row may already be gone from
// both reads; that is no shell's change either.
func TestRegistryRowGoneWhenReadingLive(t *testing.T) {
	evs, err := deriveErr(newState(), newState(), func(d *Deriver) { d.ReadsLive = true },
		withNull(ch("specific_asset_id", cdc.Delete, "id", "40"), "asset_information_id"))
	if err != nil || len(evs) != 0 {
		t.Fatalf("events %+v, err %v; want none", evs, err)
	}
}

// F38: a side row that is there while its shell is not means the replica has
// diverged, whether the row is in the state before the commit or only in the
// one after it. The deriver stops instead of dropping the event.
func TestSideRowWithoutShellIsDivergence(t *testing.T) {
	orphan := func() *fakeState { return newState().row("specific_asset_id", "5", "1") }
	cases := map[string]struct {
		pre, post *fakeState
		change    cdc.Change
	}{
		"before the commit": {orphan(), orphan(), ch("specific_asset_id_payload", cdc.Update, "specific_asset_id", "5")},
		"after the commit":  {newState(), orphan(), ch("specific_asset_id_payload", cdc.Insert, "specific_asset_id", "5")},
		"by surrogate":      {newState(), newState(), ch("thumbnail_file_element", cdc.Update, "id", "1")},
		// The deleted row is gone after the commit; the shell the walk
		// reached before it is still missing.
		"deleted row": {orphan(), newState(), withNull(ch("specific_asset_id", cdc.Delete, "id", "5"), "asset_information_id")},
		"submodel reference key": {newState().row("aas_submodel_reference", "9", "1"), newState().row("aas_submodel_reference", "9", "1"),
			ch("aas_submodel_reference_key", cdc.Insert, "id", "3", "reference_id", "9")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			evs, err := deriveErr(tc.pre, tc.post, nil, tc.change)
			if !errors.Is(err, replica.ErrDiverged) || !strings.Contains(err.Error(), "adapter_replica_state") {
				t.Fatalf("events %+v, err %v; want ErrDiverged with the re-seed step", evs, err)
			}
		})
	}
}

// With SOURCE_CONTENT_READ=live both states are the primary as it is now, so
// a later commit may have deleted the shell: skip, do not stop.
func TestSideRowWithoutShellIsSkippedWhenReadingLive(t *testing.T) {
	orphan := newState().row("specific_asset_id", "5", "1")
	evs, err := deriveErr(orphan, orphan, func(d *Deriver) { d.ReadsLive = true },
		ch("specific_asset_id_payload", cdc.Update, "specific_asset_id", "5"))
	if err != nil || len(evs) != 0 {
		t.Fatalf("events %+v, err %v; want none", evs, err)
	}
}

// With SOURCE_CONTENT_READ=live a shell that Resolve found can be gone by the
// time Derive reads it: skip, do not stop.
func TestShellGoneBeforeDeriveIsSkippedWhenReadingLive(t *testing.T) {
	pre := shellState()
	post := shellState()
	post.shells["urn:a"] = false
	evs, err := deriveErr(pre, post, func(d *Deriver) { d.ReadsLive = true },
		ch("thumbnail_file_element", cdc.Update, "id", "1"))
	if err != nil || len(evs) != 0 {
		t.Fatalf("events %+v, err %v; want none", evs, err)
	}
}

// A side row that is in neither state (a delete of a row the replica never
// had) says nothing about the shells; it is skipped.
func TestSideRowInNeitherStateIsSkipped(t *testing.T) {
	evs, err := deriveErr(newState(), newState(), nil, ch("specific_asset_id", cdc.Delete, "id", "5"))
	if err != nil || len(evs) != 0 {
		t.Fatalf("events %+v, err %v; want none", evs, err)
	}
}

// F39: a commit that writes shell A's aas row and only side rows of shell B
// yields both events, A's first.
func TestMixedCommitYieldsTheOtherShellsUpdate(t *testing.T) {
	state := func() *fakeState {
		s := shellState()
		s.bySurrogate["2"] = "urn:b"
		s.shells["urn:b"] = true
		return s.row("specific_asset_id", "30", "2")
	}
	evs, err := deriveErr(state(), state(), nil,
		ch("aas", cdc.Update, "id", "1", "aas_id", "urn:a"),
		ch("specific_asset_id_payload", cdc.Update, "specific_asset_id", "30"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || evs[0].AAS.ID() != "urn:a" || evs[1].AAS.ID() != "urn:b" || evs[1].Type != event.AasUpdated {
		t.Fatalf("events %+v, want urn:a then AasUpdated urn:b", evs)
	}
}

// Side rows of the shell whose aas row the commit writes are part of that
// shell's event: one event, whether the shell is updated, created (its rows
// resolve only after the commit, or through the commit's tuples) or deleted
// (its rows resolve from the state before the commit).
func TestSideRowsOfTheCommitsShellAddNoEvent(t *testing.T) {
	cases := map[string]struct {
		pre, post *fakeState
		changes   []cdc.Change
		want      event.AasEventType
	}{
		"updated": {shellState(), shellState(), []cdc.Change{
			ch("aas", cdc.Update, "id", "1", "aas_id", "urn:a"),
			ch("specific_asset_id_payload", cdc.Update, "specific_asset_id", "5"),
			ch("thumbnail_file_element", cdc.Update, "id", "1"),
		}, event.AasUpdated},
		"created": {newState(), shellState(), []cdc.Change{
			ch("aas", cdc.Insert, "id", "1", "aas_id", "urn:a"),
			ch("specific_asset_id", cdc.Insert, "id", "5", "asset_information_id", "1"),
			ch("specific_asset_id_payload", cdc.Insert, "specific_asset_id", "5"),
			// A row whose parent this commit does not carry resolves only
			// after the commit, to the created shell.
			ch("specific_asset_id_supplemental_semantic_id_reference_key", cdc.Insert, "id", "4", "reference_id", "8"),
		}, event.AasCreated},
		"deleted": {shellState(), newState(), []cdc.Change{
			ch("aas", cdc.Delete, "id", "1", "aas_id", "urn:a"),
			withNull(ch("specific_asset_id", cdc.Delete, "id", "5"), "asset_information_id"),
			withNull(ch("specific_asset_id_supplemental_semantic_id_reference", cdc.Delete, "id", "8"), "specific_asset_id_id"),
			ch("thumbnail_file_element", cdc.Delete, "id", "1"),
		}, event.AasDeleted},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			evs, err := deriveErr(tc.pre, tc.post, nil, tc.changes...)
			if err != nil {
				t.Fatal(err)
			}
			if len(evs) != 1 || evs[0].Type != tc.want || evs[0].AAS.ID() != "urn:a" {
				t.Fatalf("events %+v, want one %s of urn:a", evs, tc.want)
			}
		})
	}
}

// Every side table must be published and applied, or its changes never reach
// the deriver and its rows are missing from the reconstruction.
func TestSideTablesAreReplicated(t *testing.T) {
	for table := range sideLinks {
		if replica.Excluded(table) {
			t.Errorf("side table %s is excluded from the replica", table)
		}
	}
}
