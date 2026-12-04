package submodel

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// These tests pin Deriver.AttachPriorImage (#264): a commit on the submodel
// row (a PUT that changes the submodel itself) carries the submodel's
// pre-commit state on its SmUpdated, read from the replica before the apply,
// so the bridge can break the update down even with no snapshot held.

func priorDeriver() *Deriver {
	d := NewDeriver(false, slog.Default())
	d.AttachPriorImage = true
	return d
}

// putStates is a PUT of urn:sm whose element changes.
func putStates() (pre, post *fakeState, changes []cdc.Change) {
	pre, post = newState("pre"), newState("post")
	pre.sms["urn:sm"] = submodelWith(prop("Before"))
	post.sms["urn:sm"] = submodelWith(prop("After"))
	return pre, post, []cdc.Change{smRow(cdc.Delete, "1", "urn:sm"), smRow(cdc.Insert, "2", "urn:sm")}
}

// The SmUpdated of a PUT carries the pre-commit submodel as PriorSubmodel and
// the post-commit one as Submodel, each read from its own state.
func TestDerivePriorImageOnSubmodelUpdate(t *testing.T) {
	pre, post, changes := putStates()
	ev := one(t, deriveWith(t, replica.WithCommitMemo(context.Background()), priorDeriver(), pre, post, changes...))
	if ev.Type != event.SmUpdated {
		t.Fatalf("type = %v, want SmUpdated", ev.Type)
	}
	if ev.PriorSubmodel != pre.sms["urn:sm"] {
		t.Errorf("PriorSubmodel = %v, want the pre-commit submodel", ev.PriorSubmodel)
	}
	if ev.Submodel != post.sms["urn:sm"] {
		t.Errorf("Submodel = %v, want the post-commit submodel", ev.Submodel)
	}
	if n := countReads(pre, "urn:sm"); n != 1 {
		t.Errorf("pre-commit reads = %d, want 1", n)
	}
}

// The post-image the commit memo shares with the maintainer stream stays the
// post state: the prior read bypasses the memo, so no stream is handed the
// pre-commit state as the commit's result.
func TestDerivePriorImageKeepsMemoPostState(t *testing.T) {
	pre, post, changes := putStates()
	dctx := replica.WithCommitMemo(context.Background())
	ev := one(t, deriveWith(t, dctx, priorDeriver(), pre, post, changes...))
	maint := one(t, deriveWith(t, dctx, NewDeriver(true, slog.Default()), pre, post, changes...))
	if maint.Submodel != post.sms["urn:sm"] || ev.Submodel != post.sms["urn:sm"] {
		t.Fatalf("post-image: submodel stream %v, maintainer %v, want both the post state", ev.Submodel, maint.Submodel)
	}
	if maint.PriorSubmodel != nil {
		t.Errorf("maintainer stream carries a prior image")
	}
}

// Without the option, and in whole-entity mode, no prior state is read or
// attached.
func TestDerivePriorImageOnlyWhenRequested(t *testing.T) {
	wholeEntity := NewDeriver(true, slog.Default())
	wholeEntity.AttachPriorImage = true
	for name, d := range map[string]*Deriver{
		"option off":   NewDeriver(false, slog.Default()),
		"whole entity": wholeEntity,
	} {
		t.Run(name, func(t *testing.T) {
			pre, post, changes := putStates()
			ev := one(t, deriveWith(t, context.Background(), d, pre, post, changes...))
			if ev.PriorSubmodel != nil {
				t.Errorf("PriorSubmodel attached")
			}
			if len(pre.reads) != 0 {
				t.Errorf("pre-commit state read: %v", pre.reads)
			}
		})
	}
}

// A created submodel carries no prior state, and nothing is read for it.
func TestDerivePriorImageNotOnCreate(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	post.sms["urn:new"] = submodelWith(prop("P"))
	ev := one(t, deriveWith(t, context.Background(), priorDeriver(), pre, post, smRow(cdc.Insert, "2", "urn:new")))
	if ev.Type != event.SmCreated || ev.PriorSubmodel != nil {
		t.Fatalf("event = %+v, want SmCreated without a prior state", ev)
	}
	if len(pre.reads) != 0 {
		t.Errorf("pre-commit state read: %v", pre.reads)
	}
}

// A deleted submodel carries its pre-commit state as PriorSubmodel, so the
// bridge routes the delete from the BasicEventElements it declared (#291).
// Submodel stays id-only: the wire payload of a delete does not change.
func TestDerivePriorImageOnDelete(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	gone := aastypes.NewSubmodel("urn:gone")
	gone.SetSubmodelElements([]aastypes.ISubmodelElement{prop("P")})
	pre.sms["urn:gone"] = gone
	ev := one(t, deriveWith(t, context.Background(), priorDeriver(), pre, post, smRow(cdc.Delete, "3", "urn:gone")))
	if ev.Type != event.SmDeleted || ev.PriorSubmodel != gone {
		t.Fatalf("event = %+v, want SmDeleted with the pre-commit state", ev)
	}
	if ev.Submodel == nil || ev.Submodel.ID() != "urn:gone" || len(ev.Submodel.SubmodelElements()) != 0 {
		t.Errorf("Submodel = %+v, want id-only urn:gone", ev.Submodel)
	}
}

// A delete whose prior state cannot be read still goes out, id-only: the
// bridge then routes it against its index.
func TestDerivePriorImageOnDeleteMissingInReplica(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	ev := one(t, deriveWith(t, context.Background(), priorDeriver(), pre, post, smRow(cdc.Delete, "3", "urn:gone")))
	if ev.Type != event.SmDeleted || ev.PriorSubmodel != nil || ev.Submodel.ID() != "urn:gone" {
		t.Fatalf("event = %+v, want an id-only SmDeleted", ev)
	}
}

// Without the option no prior state is read for a delete either.
func TestDerivePriorImageNotOnDeleteWithoutOption(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	pre.sms["urn:gone"] = aastypes.NewSubmodel("urn:gone")
	ev := one(t, deriveWith(t, context.Background(), NewDeriver(false, slog.Default()), pre, post, smRow(cdc.Delete, "3", "urn:gone")))
	if ev.PriorSubmodel != nil || len(pre.reads) != 0 {
		t.Fatalf("event = %+v, reads %v; want no prior state and no read", ev, pre.reads)
	}
}

// Two submodels updated in one commit each get their own prior state.
func TestDerivePriorImagePerSubmodel(t *testing.T) {
	pre, post := newState("pre"), newState("post")
	for _, id := range []string{"urn:a", "urn:b"} {
		before, after := aastypes.NewSubmodel(id), aastypes.NewSubmodel(id)
		before.SetSubmodelElements([]aastypes.ISubmodelElement{prop("Before")})
		after.SetSubmodelElements([]aastypes.ISubmodelElement{prop("After")})
		pre.sms[id], post.sms[id] = before, after
	}
	evs := deriveWith(t, context.Background(), priorDeriver(), pre, post,
		smRow(cdc.Update, "1", "urn:a"), smRow(cdc.Update, "2", "urn:b"))
	if len(evs) != 2 {
		t.Fatalf("events = %+v, want two updates", evs)
	}
	for _, ev := range evs {
		id := ev.Submodel.ID()
		if ev.PriorSubmodel != pre.sms[id] {
			t.Errorf("%s: PriorSubmodel = %v, want its own pre-commit state", id, ev.PriorSubmodel)
		}
	}
}

// A submodel the replica does not hold before the commit gets no prior state;
// the update itself still goes out (the bridge falls back to its snapshot).
func TestDerivePriorImageMissingInReplica(t *testing.T) {
	pre, post, changes := putStates()
	delete(pre.sms, "urn:sm")
	ev := one(t, deriveWith(t, context.Background(), priorDeriver(), pre, post, changes...))
	if ev.Type != event.SmUpdated || ev.PriorSubmodel != nil || ev.Submodel != post.sms["urn:sm"] {
		t.Fatalf("event = %+v, want SmUpdated with the post state and no prior", ev)
	}
}

// Any other failure to read the prior state does not halt the replica: the
// prior state only enriches the event, so the update goes out without it.
func TestDerivePriorImageReadFailure(t *testing.T) {
	pre, post, changes := putStates()
	// The identifiers come from the tuples, so only the prior read fails.
	pre.err = errors.New("pre-commit state not reconstructable")
	ev := one(t, deriveWith(t, context.Background(), priorDeriver(), pre, post, changes...))
	if ev.Type != event.SmUpdated || ev.PriorSubmodel != nil || ev.Submodel != post.sms["urn:sm"] {
		t.Fatalf("event = %+v, want SmUpdated with the post state and no prior", ev)
	}
}

// A submodel that the replica lacks before the commit is logged as missing,
// not as unreadable: BaSyx' read path reports it as readapi.ErrNotFound.
func TestDerivePriorImageMissingIsLoggedAsMissing(t *testing.T) {
	pre, post, changes := putStates()
	delete(pre.sms, "urn:sm")
	var logged bytes.Buffer
	d := NewDeriver(false, slog.New(slog.NewTextHandler(&logged, nil)))
	d.AttachPriorImage = true
	ev := one(t, deriveWith(t, replica.WithCommitMemo(context.Background()), d, pre, post, changes...))
	if ev.PriorSubmodel != nil {
		t.Fatalf("PriorSubmodel = %v, want none", ev.PriorSubmodel)
	}
	if !strings.Contains(logged.String(), `reason="missing in the replica"`) {
		t.Fatalf("log = %s, want reason \"missing in the replica\"", logged.String())
	}
}
