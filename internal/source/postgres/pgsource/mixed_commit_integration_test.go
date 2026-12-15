//go:build integration

package pgsource

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// collectItems is collect with the whole stream items, for their flags.
func collectItems(ctx context.Context, t *testing.T, p *Process, stream string, want int) []mirror.StreamItem {
	t.Helper()
	src, err := p.Source(stream)
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)
	var out []mirror.StreamItem
	deadline := time.After(60 * time.Second)
	for len(out) < want {
		select {
		case it, ok := <-items:
			if !ok {
				t.Fatalf("%s stream closed after %d items: %v", stream, len(out), p.Err())
			}
			out = append(out, it)
			src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
		case <-deadline:
			return out
		}
	}
	return out
}

// TestMixedCommitEmitsBothSubmodels: one primary transaction changes submodel
// A itself (its idShort, so its row) and an element of submodel B, whose own
// row it leaves alone. REST writes one submodel per transaction, so the
// commits are written directly; an AASX import or another writer of the
// database can produce them.
//
// Three such commits reach B differently: a value-only detail row (its owner
// is read from the replica), a submodel_element tuple (its owner is in the
// tuple), and the BasicEventElement row (which marks the commit as changing
// registrations). Each yields A's submodel event and B's element event in
// the submodel stream, and both submodels whole in the maintainer stream.
// A fourth commit writes the BEE state it already holds: since unchanged content yields no event, only A's
// events remain. A fifth commit, touching only A, stands where a leaked B
// event would, so both streams prove that B's event is absent.
func TestMixedCommitEmitsBothSubmodels(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	const smA, smB = "urn:mixed:a", "urn:mixed:b"
	must(t, st.API.CreateSubmodel(itest.GoSubmodelWithCollection(smA, "Coll", "a1")))
	subB := itest.GoSubmodelWithCollection(smB, "Coll", "b1")
	subB["submodelElements"] = append(subB["submodelElements"].([]any),
		parityBEE("Evt", akModelRef(akKey("Submodel", smB), akKey("Property", "top")), nil, nil, "t", "output", "on"))
	must(t, st.API.CreateSubmodel(subB))

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: "mixed_commit",
		Streams: priorImageStreams(), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	primary, err := pgxpool.New(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(primary.Close)
	elementOfB := `(SELECT se.id FROM submodel_element se JOIN submodel s ON s.id = se.submodel_id
		WHERE s.submodel_identifier = '` + smB + `' AND se.idshort_path = '%s')`
	commits := []struct {
		name, sql, path string
		marked          bool
	}{
		{"value-only detail row", `UPDATE property_element SET value_text = 'mixed' WHERE id = ` + fmt.Sprintf(elementOfB, "top"), "top", false},
		{"submodel_element tuple", `UPDATE submodel_element SET category = 'PARAMETER' WHERE id = ` + fmt.Sprintf(elementOfB, "top"), "top", false},
		// The BEE is created on (StateOfEventOn = 0). Writing the state it
		// holds would leave the content unchanged, and the replica check
		// would rightly derive no event for B.
		{"BasicEventElement row", `UPDATE basic_event_element SET state = 1 WHERE id = ` + fmt.Sprintf(elementOfB, "Evt"), "Evt", true},
	}
	for i, c := range commits {
		tx, err := primary.Begin(ctx)
		must(t, err)
		_, err = tx.Exec(ctx, `UPDATE submodel SET id_short = $1 WHERE submodel_identifier = $2`, fmt.Sprintf("renamedA%d", i), smA)
		must(t, err)
		tag, err := tx.Exec(ctx, c.sql)
		must(t, err)
		if tag.RowsAffected() != 1 {
			t.Fatalf("%s: %d rows of B changed, want 1", c.name, tag.RowsAffected())
		}
		must(t, tx.Commit(ctx))
	}
	// A fourth mixed commit whose part in B writes the state the BEE now
	// holds: only A's events remain, and nothing marks the commit as
	// changing registrations.
	tx, err := primary.Begin(ctx)
	must(t, err)
	_, err = tx.Exec(ctx, `UPDATE submodel SET id_short = 'renamedAnoop' WHERE submodel_identifier = $1`, smA)
	must(t, err)
	_, err = tx.Exec(ctx, `UPDATE basic_event_element SET state = 1 WHERE id = `+fmt.Sprintf(elementOfB, "Evt"))
	must(t, err)
	must(t, tx.Commit(ctx))
	_, err = primary.Exec(ctx, `UPDATE submodel SET id_short = 'renamedAsentinel' WHERE submodel_identifier = $1`, smA)
	must(t, err)
	const tail = 2 // the no-op commit's event and the sentinel's

	items := collectItems(ctx, t, p, "submodel", 2*len(commits)+tail)
	if len(items) != 2*len(commits)+tail {
		var got []string
		for _, it := range items {
			got = append(got, describe(t, it.Event))
		}
		t.Fatalf("submodel stream: %d items, want %d: %v", len(items), 2*len(commits)+tail, got)
	}
	for _, it := range items[2*len(commits):] {
		if ev := it.Event.(*event.SubmodelEvent); ev.Type != event.SmUpdated || ev.Submodel.ID() != smA || it.ChangesRegistrations {
			t.Errorf("unchanged BEE state, then sentinel: event %s (ChangesRegistrations %v), want only SM_UPDATED of %s, unmarked",
				describe(t, ev), it.ChangesRegistrations, smA)
		}
	}
	for i, c := range commits {
		sm, el := items[2*i].Event.(*event.SubmodelEvent), items[2*i+1].Event.(*event.SubmodelEvent)
		if sm.Type != event.SmUpdated || sm.Submodel.ID() != smA {
			t.Errorf("%s: first event %s, want SM_UPDATED of %s", c.name, describe(t, sm), smA)
		}
		if el.Type != event.SmeUpdated || el.SubmodelID != smB || el.ElementIDShortPath != c.path {
			t.Errorf("%s: second event %s, want SME_UPDATED of %s at %s", c.name, describe(t, el), smB, c.path)
		}
		if items[2*i].CommitID != items[2*i+1].CommitID {
			t.Errorf("%s: the two events carry different commits", c.name)
		}
		for _, it := range items[2*i : 2*i+2] {
			if it.ChangesRegistrations != c.marked {
				t.Errorf("%s: ChangesRegistrations = %v, want %v", c.name, it.ChangesRegistrations, c.marked)
			}
		}
	}

	maint := collectItems(ctx, t, p, "maintainer", 2*len(commits)+tail)
	if len(maint) != 2*len(commits)+tail {
		t.Fatalf("maintainer stream: %d items, want %d", len(maint), 2*len(commits)+tail)
	}
	for _, it := range maint[2*len(commits):] {
		if ev := it.Event.(*event.SubmodelEvent); ev.Type != event.SmUpdated || ev.Submodel.ID() != smA {
			t.Errorf("unchanged BEE state, then sentinel: maintainer event %s, want SM_UPDATED of %s only", describe(t, ev), smA)
		}
	}
	for i, c := range commits {
		for j, want := range []string{smA, smB} {
			ev := maint[2*i+j].Event.(*event.SubmodelEvent)
			if ev.Type != event.SmUpdated || ev.Submodel.ID() != want {
				t.Errorf("%s: maintainer event %d = %s, want SM_UPDATED of %s", c.name, j, describe(t, ev), want)
			}
		}
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
}
