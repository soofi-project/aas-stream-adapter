//go:build integration

package pgsource

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// postImageStreams are the bridge's two submodel streams in the observable
// perspective: the submodel stream with post-images and the maintainer.
func postImageStreams() []Stream {
	log := gateLogger()
	d := pgSubmodel.NewDeriver(false, log)
	d.AttachPostImage = true
	return []Stream{
		{Name: "submodel", SourceName: pgSubmodel.SourceName, Deriver: d, ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables},
		{Name: "maintainer", SourceName: pgSubmodel.SourceName + "-maintainer",
			Deriver: pgSubmodel.NewDeriver(true, log), ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables},
	}
}

// postImage renders a submodel's top-level elements in idShort order:
// collections with their children, properties with their value.
func postImage(t *testing.T, sm aastypes.ISubmodel) string {
	t.Helper()
	var parts []string
	for _, el := range sm.SubmodelElements() {
		if _, ok := el.(aastypes.ISubmodelElementCollection); ok {
			parts = append(parts, fmt.Sprintf("%s[%s]", deref(el.IDShort()), children(t, el)))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%s", deref(el.IDShort()), value(t, el)))
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

// TestGatePostImagePerCommit: with every commit already on the primary before
// the engine starts, each element event of the post-image stream carries its
// submodel as its own commit left it -- not the final state, and not the state
// of another commit of the same batch, though the maintainer stream reads the
// same submodels in the same transaction and the reconstruction is shared per
// commit.
func TestGatePostImagePerCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	p, _ := runBacklogWith(ctx, t, false, postImageStreams())

	evs := collect(ctx, t, p, "submodel", len(wantSubmodel))
	if got := describeAll(t, evs); strings.Join(got, "\n") != strings.Join(wantSubmodel, "\n") {
		t.Fatalf("submodel stream:\n got\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(wantSubmodel, "\n  "))
	}
	var got []string
	for _, e := range evs {
		ev := e.(*event.SubmodelEvent)
		switch ev.Type {
		case event.SmeCreated, event.SmeUpdated, event.SmeDeleted:
		default:
			continue
		}
		if ev.Submodel == nil {
			t.Fatalf("%s: element event without post-image", describe(t, ev))
		}
		got = append(got, fmt.Sprintf("%s -> %s", describe(t, ev), postImage(t, ev.Submodel)))
	}
	// The four events of op 2 share one commit, so they carry the same
	// post-image: the per-commit memo serves every event of its commit.
	want := []string{
		"SME_UPDATED urn:gate:sm/Coll.a1 p1 -> Coll[a1=p1,b1=v-b1] top=t0",
		"SME_DELETED urn:gate:sm/Coll.a1 -> Coll[a2=v-a2,b2=v-b2] top=t0",
		"SME_DELETED urn:gate:sm/Coll.b1 -> Coll[a2=v-a2,b2=v-b2] top=t0",
		"SME_CREATED urn:gate:sm/Coll.a2 v-a2 -> Coll[a2=v-a2,b2=v-b2] top=t0",
		"SME_CREATED urn:gate:sm/Coll.b2 v-b2 -> Coll[a2=v-a2,b2=v-b2] top=t0",
		"SME_UPDATED urn:gate:sm/Coll.a2 p2 -> Coll[a2=p2,b2=v-b2] top=t0",
		"SME_UPDATED urn:gate:sm/top t1 -> Coll[a2=p2,b2=v-b2] top=t1",
		"SME_DELETED urn:gate:sm/Coll.b2 -> Coll[a2=p2] top=t1",
		"SME_DELETED urn:gate:sm/top -> Coll[a2=p2]",
		"SME_UPDATED urn:gate:sm2/Coll2.x2 x1 -> Coll2[x2=x1] top=t0",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("post-images:\n got\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
	if n := p.engine.LargestBatch(); n < 2 {
		t.Fatalf("largest batch %d: the backlog was not batched, so the per-commit memo is untested", n)
	}
}
