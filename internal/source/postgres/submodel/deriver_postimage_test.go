package submodel

import (
	"context"
	"log/slog"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// deriveWith runs Resolve against pre and Derive against post with d and the
// Derive context dctx, as the engine does around the apply.
func deriveWith(t *testing.T, dctx context.Context, d *Deriver, pre, post *fakeState, changes ...cdc.Change) []*event.SubmodelEvent {
	t.Helper()
	d.reader = func(q pgq.Querier) stateReader {
		if q.(stateQuerier).name == "pre" {
			return pre
		}
		return post
	}
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{}, CommitTime: time.Unix(1700000000, 0)}
	for _, c := range changes {
		tg.Tables[c.Table] = true
	}
	dv, err := d.Resolve(context.Background(), preQ, tg)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	evs, err := dv.Derive(dctx, postQ)
	if err != nil {
		t.Fatalf("derive: %v", err)
	}
	out := make([]*event.SubmodelEvent, len(evs))
	for i, e := range evs {
		out[i] = e.(*event.SubmodelEvent)
	}
	return out
}

func attachingDeriver() *Deriver {
	d := NewDeriver(false, slog.Default())
	d.AttachPostImage = true
	return d
}

// countReads counts the post-state reads of submodel smID.
func countReads(f *fakeState, smID string) int {
	n := 0
	for _, r := range f.reads {
		if r == "submodel:"+smID {
			n++
		}
	}
	return n
}

// elementCommitStates is a commit that updates root 10 and deletes root 12
// of urn:sm: one update and one delete event.
func elementCommitStates() (pre, post *fakeState, changes []cdc.Change) {
	pre, post = newState("pre"), newState("post")
	pre.owners["10"] = [2]string{"urn:sm", "10"}
	pre.paths["10"] = "Prop"
	pre.idents["1"] = "urn:sm"
	post.elems["10"] = prop("Prop")
	post.sms["urn:sm"] = submodelWith(prop("Prop"))
	changes = []cdc.Change{
		change("property_element", cdc.Update, "id", "10"),
		smeTuple(cdc.Delete, "12", "1", "", "Gone"),
	}
	return pre, post, changes
}

// TestDeriveAttachPostImage: with the option every element event, the delete
// included, carries the submodel as the commit left it; without it none does
// and the delete still reads nothing.
func TestDeriveAttachPostImage(t *testing.T) {
	pre, post, changes := elementCommitStates()
	evs := deriveWith(t, replica.WithCommitMemo(context.Background()), attachingDeriver(), pre, post, changes...)
	if len(evs) != 2 {
		t.Fatalf("events = %+v, want update and delete", evs)
	}
	for _, ev := range evs {
		if ev.Submodel != post.sms["urn:sm"] {
			t.Errorf("%s %s: Submodel = %v, want the post-commit submodel", ev.Type, ev.ElementIDShortPath, ev.Submodel)
		}
	}
	if n := countReads(post, "urn:sm"); n != 1 {
		t.Errorf("submodel reconstructed %d times for one commit, want 1", n)
	}
	if len(pre.reads) != 0 {
		t.Errorf("content read from the pre-commit state: %v", pre.reads)
	}

	pre, post, changes = elementCommitStates()
	for _, ev := range deriveWith(t, context.Background(), NewDeriver(false, slog.Default()), pre, post, changes...) {
		if ev.Submodel != nil {
			t.Errorf("%s: post-image attached without the option", ev.Type)
		}
	}
	if n := countReads(post, "urn:sm"); n != 0 {
		t.Errorf("submodel read %d times without the option, want 0", n)
	}
}

// TestDeriveAttachPostImageReadFailure: a failing post-commit read fails the
// commit instead of emitting an event without its post-image.
func TestDeriveAttachPostImageReadFailure(t *testing.T) {
	pre, post, changes := elementCommitStates()
	delete(post.sms, "urn:sm")
	d := attachingDeriver()
	d.reader = func(q pgq.Querier) stateReader {
		if q.(stateQuerier).name == "pre" {
			return pre
		}
		return post
	}
	tg := cdc.TxGroup{Changes: changes, Tables: map[string]bool{"property_element": true, "submodel_element": true}}
	dv, err := d.Resolve(context.Background(), preQ, tg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dv.Derive(context.Background(), postQ); err == nil {
		t.Fatal("Derive succeeded without the post-image")
	}
}

// TestDeriveSharesPostImageAcrossStreams: within one commit the maintainer
// stream and the attaching submodel stream reconstruct the submodel once and
// carry the same instance; a new commit (a new memo) reads it again, so no
// commit is handed another commit's state.
func TestDeriveSharesPostImageAcrossStreams(t *testing.T) {
	pre, post, changes := elementCommitStates()
	dctx := replica.WithCommitMemo(context.Background())
	maint := deriveWith(t, dctx, NewDeriver(true, slog.Default()), pre, post, changes...)
	elems := deriveWith(t, dctx, attachingDeriver(), pre, post, changes...)
	if n := countReads(post, "urn:sm"); n != 1 {
		t.Fatalf("submodel reconstructed %d times for two streams of one commit, want 1", n)
	}
	if len(maint) != 1 || maint[0].Submodel == nil || elems[0].Submodel != maint[0].Submodel {
		t.Fatalf("streams do not share the post-image: maintainer %+v, element %+v", maint, elems)
	}

	// The next commit changed the submodel. A fresh memo reads the new state.
	next := submodelWith(prop("Prop"), prop("Added"))
	post.sms["urn:sm"] = next
	again := deriveWith(t, replica.WithCommitMemo(context.Background()), attachingDeriver(), pre, post, changes...)
	if again[0].Submodel != next {
		t.Fatalf("second commit carries %v, want its own post-image", again[0].Submodel)
	}
	if n := countReads(post, "urn:sm"); n != 2 {
		t.Fatalf("reads = %d after two commits, want 2", n)
	}
}

// TestDeriveWithoutEngineMemo: without the engine's memo each Derive call
// still reconstructs a submodel once for all its events (here an update and
// a delete of the same submodel), but two calls do not share it.
func TestDeriveWithoutEngineMemo(t *testing.T) {
	pre, post, changes := elementCommitStates()
	evs := deriveWith(t, context.Background(), attachingDeriver(), pre, post, changes...)
	if n := countReads(post, "urn:sm"); n != 1 {
		t.Fatalf("reads = %d for two events of one submodel, want 1", n)
	}
	if evs[0].Submodel == nil || evs[0].Submodel != evs[1].Submodel {
		t.Fatalf("events of one submodel do not share the post-image")
	}
	deriveWith(t, context.Background(), NewDeriver(true, slog.Default()), pre, post, changes...)
	if n := countReads(post, "urn:sm"); n != 2 {
		t.Fatalf("reads = %d after a second call without a memo, want 2", n)
	}
}

func submodelWith(elems ...aastypes.ISubmodelElement) aastypes.ISubmodel {
	sm := aastypes.NewSubmodel("urn:sm")
	sm.SetSubmodelElements(elems)
	return sm
}
