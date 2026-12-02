package submodel

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// An element tuple names a submodel surrogate the replica before the commit
// does not have. The commit does not create it (no submodel row), so the
// replica has diverged, on the element path and in the foreign part of a
// mixed commit alike.
func TestResolveElementOfMissingSubmodelDiverges(t *testing.T) {
	cases := map[string][]cdc.Change{
		"element-only commit": {smeTuple(cdc.Insert, "90", "9", "", "Lost")},
		"foreign part of a mixed commit": {
			smRow(cdc.Update, "1", "urn:a"),
			smeTuple(cdc.Insert, "90", "9", "", "Lost"),
		},
	}
	for name, changes := range cases {
		t.Run(name, func(t *testing.T) {
			pre, post := mixedStates()
			_, err := derive(t, false, pre, post, changes...)
			if !errors.Is(err, replica.ErrDiverged) {
				t.Fatalf("err = %v, want ErrDiverged", err)
			}
		})
	}
}

// With SOURCE_CONTENT_READ=live, Resolve reads the primary as it is now: a
// later commit may have deleted the submodel. The element is skipped.
func TestResolveElementOfMissingSubmodelLive(t *testing.T) {
	pre, post := mixedStates()
	d := NewDeriver(false, nil)
	d.ReadsLive = true
	d.reader = newDeriverReader(pre)
	dv, err := d.Resolve(t.Context(), preQ, groupOf(smeTuple(cdc.Insert, "90", "9", "", "Lost")))
	if err != nil {
		t.Fatalf("live mode: %v, want the element skipped", err)
	}
	d.reader = newDeriverReader(post)
	evs, err := dv.Derive(t.Context(), postQ)
	if err != nil || len(evs) != 0 {
		t.Fatalf("live mode: events %v, err %v; want none", evs, err)
	}
}

// detailRowOfMissingSubmodel are the states for a commit that writes only an
// element's detail row (a PATCH $value writes only property_element), whose
// element the replica has but whose submodel it has lost. The owner query
// finds the element without a submodel, before the apply or, for a change
// it could not place before, after it.
func detailRowOfMissingSubmodel() map[string]func() (pre, post *fakeState) {
	return map[string]func() (pre, post *fakeState){
		"before the apply": func() (pre, post *fakeState) {
			pre, post = newState("pre"), newState("post")
			pre.owners["10"] = [2]string{"", "10"}
			return pre, post
		},
		"after the apply": func() (pre, post *fakeState) {
			pre, post = newState("pre"), newState("post")
			post.owners["10"] = [2]string{"", "10"}
			return pre, post
		},
	}
}

func TestResolveDetailRowOfMissingSubmodelDiverges(t *testing.T) {
	for name, states := range detailRowOfMissingSubmodel() {
		t.Run(name, func(t *testing.T) {
			pre, post := states()
			_, err := derive(t, false, pre, post, change("property_element", cdc.Update, "id", "10"))
			if !errors.Is(err, replica.ErrDiverged) {
				t.Fatalf("err = %v, want ErrDiverged", err)
			}
		})
	}
}

// With SOURCE_CONTENT_READ=live the change is skipped, as on the element-row
// path.
func TestResolveDetailRowOfMissingSubmodelLive(t *testing.T) {
	for name, states := range detailRowOfMissingSubmodel() {
		t.Run(name, func(t *testing.T) {
			pre, post := states()
			d := NewDeriver(false, slog.Default())
			d.ReadsLive = true
			d.reader = newDeriverReader(pre)
			dv, err := d.Resolve(t.Context(), preQ, groupOf(change("property_element", cdc.Update, "id", "10")))
			if err != nil {
				t.Fatalf("live mode: %v, want the change skipped", err)
			}
			d.reader = newDeriverReader(post)
			evs, err := dv.Derive(t.Context(), postQ)
			if err != nil || len(evs) != 0 {
				t.Fatalf("live mode: events %v, err %v; want none", evs, err)
			}
		})
	}
}
