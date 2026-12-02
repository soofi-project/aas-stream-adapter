package submodel

import (
	"errors"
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
