//go:build integration

package pgsource

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// TestElementGranularEventsOnBasyxGo drives BaSyx Go 1.1.6 through the
// writes whose WAL shapes decide element granularity (#333), one commit
// each, and pins the events the submodel stream reports: the changed
// element itself, never the top-level element around it; a created or
// deleted container once; a list as a whole; a rename and a type change as
// delete plus create. The shapes it covers were probed on the stack:
// container PUTs rewrite the container's payload row with empty lists and
// shift the siblings' positions, a commit with a delete hands every row to
// the deriver, and a rename rewrites every descendant's path.
func TestElementGranularEventsOnBasyxGo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	api := st.API
	const sm = "urn:granular:sm"
	must(t, api.CreateSubmodel(itest.GoSubmodelWithCollection(sm, "Coll", "a1", "b1")))
	must(t, api.CreateElement(sm, "", map[string]any{"modelType": "SubmodelElementList", "idShort": "List",
		"typeValueListElement": "Property", "valueTypeListElement": "xs:string",
		"value": []any{map[string]any{"modelType": "Property", "valueType": "xs:string", "value": "i0"}}}))

	p, evs := openGranular(ctx, t, st, "granular_slot")

	coll := func(desc bool, children ...any) map[string]any {
		c := map[string]any{"modelType": "SubmodelElementCollection", "idShort": "Coll", "value": children}
		if desc {
			c["description"] = []any{map[string]any{"language": "en", "text": "desc"}}
		}
		return c
	}
	steps := []struct {
		name  string
		write func() error
		want  []string
	}{
		{"nested PATCH", func() error { return api.PatchValue(sm, "Coll.a1", "a1-new") },
			[]string{"SME_UPDATED Coll.a1"}},
		{"container PUT changing one child", func() error {
			return api.PutElement(sm, "Coll", coll(false, itest.GoProperty("a1", "a1-new"), itest.GoProperty("b1", "b1-new")))
		}, []string{"SME_UPDATED Coll.b1"}},
		{"container PUT prepending a child", func() error {
			return api.PutElement(sm, "Coll", coll(false, itest.GoProperty("z0", "z"), itest.GoProperty("a1", "a1-new"), itest.GoProperty("b1", "b1-new")))
		}, []string{"SME_CREATED Coll.z0"}},
		{"container's own description", func() error {
			return api.PutElement(sm, "Coll", coll(true, itest.GoProperty("z0", "z"), itest.GoProperty("a1", "a1-new"), itest.GoProperty("b1", "b1-new")))
		}, []string{"SME_UPDATED Coll"}},
		{"nested container created with children", func() error {
			return api.CreateElement(sm, "Coll", itest.GoCollection("Sub", "xa", "ya"))
		}, []string{"SME_CREATED Coll.Sub"}},
		{"type change under the same path", func() error {
			return api.PutElement(sm, "Coll", coll(true, itest.GoProperty("z0", "z"), itest.GoProperty("b1", "b1-new"),
				itest.GoCollection("a1", "qa"), itest.GoCollection("Sub", "xa", "ya")))
		}, []string{"SME_DELETED Coll.a1", "SME_CREATED Coll.a1"}},
		{"nested container deleted", func() error { return api.DeleteElement(sm, "Coll.Sub") },
			[]string{"SME_DELETED Coll.Sub"}},
		{"rename through the element endpoint", func() error {
			raw, err := api.GetElement(sm, "Coll")
			if err != nil {
				return err
			}
			return api.PutElement(sm, "Coll", json.RawMessage(strings.Replace(string(raw), `"idShort":"Coll"`, `"idShort":"Coll2"`, 1)))
		}, []string{"SME_DELETED Coll", "SME_CREATED Coll2"}},
		{"list item appended", func() error {
			return api.CreateElement(sm, "List", map[string]any{"modelType": "Property", "valueType": "xs:string", "value": "i1"})
		}, []string{"SME_UPDATED List"}},
		{"list item patched", func() error { return api.PatchValue(sm, "List[0]", "i0-new") },
			[]string{"SME_UPDATED List"}},
		{"nested PATCH after the rename", func() error { return api.PatchValue(sm, "Coll2.b1", "b1-again") },
			[]string{"SME_UPDATED Coll2.b1"}},
	}
	for _, s := range steps {
		must(t, s.write())
		got := expectEvents(t, evs, s.name, s.want, false)
		for _, ev := range got {
			if strings.Contains(ev.ElementIDShortPath, ".") && !slices.Equal(ev.AncestorKeyTypes, []string{"SubmodelElementCollection"}) {
				t.Errorf("%s: %s AncestorKeyTypes = %v", s.name, ev.ElementIDShortPath, ev.AncestorKeyTypes)
			}
		}
		if s.name == "nested PATCH" {
			if id := got[0].Element.IDShort(); id == nil || *id != "a1" {
				t.Errorf("nested PATCH payload is not the property a1: %v", got[0].Element)
			}
		}
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
}

// openGranular opens a process with the adapter's submodel stream and
// returns its events as they arrive.
func openGranular(ctx context.Context, t *testing.T, st itest.BasyxGoStack, slot string) (*Process, <-chan *event.SubmodelEvent) {
	t.Helper()
	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: slot,
		Streams: []Stream{{Name: "submodel", SourceName: pgSubmodel.SourceName,
			Deriver: pgSubmodel.NewDeriver(false, gateLogger()), ReplicaIdentityFull: pgSubmodel.ReplicaIdentityFullTables}},
		Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)
	src, err := p.Source("submodel")
	must(t, err)
	items, err := src.Start(ctx, nil)
	must(t, err)
	evs := make(chan *event.SubmodelEvent, 64)
	go func() {
		for it := range items {
			if ev, ok := it.Event.(*event.SubmodelEvent); ok {
				evs <- ev
			}
			src.(mirror.CheckpointConfirmer).ConfirmCheckpoint(it.Checkpoint)
		}
	}()
	return p, evs
}

// expectEvents waits for the events of one write and requires them to equal
// want, rendered as "TYPE path", or with ancestors as "TYPE path
// [ancestor key types]". Nothing more may follow for the write, and every
// event but a delete carries its element.
func expectEvents(t *testing.T, evs <-chan *event.SubmodelEvent, name string, want []string, ancestors bool) []*event.SubmodelEvent {
	t.Helper()
	var got []*event.SubmodelEvent
	deadline := time.After(30 * time.Second)
wait:
	for len(got) < len(want) {
		select {
		case ev := <-evs:
			got = append(got, ev)
		case <-deadline:
			break wait
		}
	}
	select {
	case ev := <-evs:
		got = append(got, ev)
	case <-time.After(2 * time.Second):
	}
	var desc []string
	for _, ev := range got {
		d := ev.Type.String() + " " + ev.ElementIDShortPath
		if ancestors {
			d += " [" + strings.Join(ev.AncestorKeyTypes, ",") + "]"
		}
		desc = append(desc, d)
	}
	if !slices.Equal(desc, want) {
		t.Fatalf("%s: events %v, want %v", name, desc, want)
	}
	for _, ev := range got {
		if ev.Type != event.SmeDeleted && ev.Element == nil {
			t.Errorf("%s: %s %s carries no element", name, ev.Type, ev.ElementIDShortPath)
		}
	}
	return got
}

// TestElementGranularNestingOnBasyxGo pins how collections, lists and
// entities nested in each other are reported on BaSyx Go 1.1.6 (#333): a
// change inside a collection or entity at the changed element, typed below
// every container; any change inside a list, its items being collections
// too, as one update of the list; an empty collection's first child as a
// create of the child; a collection replaced by a list as delete plus
// create.
func TestElementGranularNestingOnBasyxGo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)
	api := st.API
	const sm = "urn:nesting:sm"
	item := func(v string) map[string]any {
		return map[string]any{"modelType": "SubmodelElementCollection", "value": []any{itest.GoProperty("Pv", v)}}
	}
	list := func(items ...any) map[string]any {
		return map[string]any{"modelType": "SubmodelElementList", "idShort": "Items",
			"typeValueListElement": "SubmodelElementCollection", "value": items}
	}
	smc := func(idShort string, children ...any) map[string]any {
		return map[string]any{"modelType": "SubmodelElementCollection", "idShort": idShort, "value": children}
	}
	must(t, api.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": sm, "idShort": "Nesting",
		"submodelElements": []any{
			smc("Outer", smc("Inner", itest.GoProperty("Pv", "1"))),
			smc("Coll", itest.GoProperty("Xv", "1"), list(item("a"), item("b"))),
			map[string]any{"modelType": "Entity", "idShort": "Ent", "entityType": "SelfManagedEntity",
				"globalAssetId": "urn:asset:e", "statements": []any{itest.GoProperty("St", "1")}},
		},
	}))
	p, evs := openGranular(ctx, t, st, "nesting_slot")

	const smcKey, entKey = "SubmodelElementCollection", "Entity"
	described := smc("Dc", itest.GoProperty("Xv", "2"))
	described["description"] = []any{map[string]any{"language": "en", "text": "desc"}}
	steps := []struct {
		name  string
		write func() error
		want  []string
	}{
		{"leaf two collections deep", func() error { return api.PatchValue(sm, "Outer.Inner.Pv", "2") },
			[]string{"SME_UPDATED Outer.Inner.Pv [" + smcKey + "," + smcKey + "]"}},
		{"collection inside a list item", func() error { return api.PatchValue(sm, "Coll.Items[0].Pv", "a2") },
			[]string{"SME_UPDATED Coll.Items [" + smcKey + "]"}},
		{"list item appended", func() error { return api.CreateElement(sm, "Coll.Items", item("c")) },
			[]string{"SME_UPDATED Coll.Items [" + smcKey + "]"}},
		{"list item deleted", func() error { return api.PutElement(sm, "Coll.Items", list(item("b"), item("c"))) },
			[]string{"SME_UPDATED Coll.Items [" + smcKey + "]"}},
		{"list item prepended", func() error { return api.PutElement(sm, "Coll.Items", list(item("z"), item("b"), item("c"))) },
			[]string{"SME_UPDATED Coll.Items [" + smcKey + "]"}},
		// A list is ordered: swapping two items changes the list even when no
		// item changes. Pinned on both backends, since a write that only
		// moves positions is no change for a collection.
		{"list items swapped", func() error { return api.PutElement(sm, "Coll.Items", list(item("b"), item("z"), item("c"))) },
			[]string{"SME_UPDATED Coll.Items [" + smcKey + "]"}},
		{"empty collection created", func() error { return api.CreateElement(sm, "", smc("Dc")) },
			[]string{"SME_CREATED Dc []"}},
		{"its first child", func() error { return api.CreateElement(sm, "Dc", itest.GoProperty("Xv", "1")) },
			[]string{"SME_CREATED Dc.Xv [" + smcKey + "]"}},
		{"own attributes and a child in one PUT", func() error { return api.PutElement(sm, "Dc", described) },
			[]string{"SME_UPDATED Dc []", "SME_UPDATED Dc.Xv [" + smcKey + "]"}},
		{"entity statement", func() error { return api.PatchValue(sm, "Ent.St", "2") },
			[]string{"SME_UPDATED Ent.St [" + entKey + "]"}},
		{"collection replaced by a list", func() error {
			return api.PutElement(sm, "Outer", smc("Outer", map[string]any{"modelType": "SubmodelElementList", "idShort": "Inner",
				"typeValueListElement": "SubmodelElementCollection", "value": []any{item("q")}}))
		}, []string{"SME_DELETED Outer.Inner [" + smcKey + "]", "SME_CREATED Outer.Inner [" + smcKey + "]"}},
	}
	for _, s := range steps {
		must(t, s.write())
		got := expectEvents(t, evs, s.name, s.want, true)
		if s.name == "collection inside a list item" {
			if mt := got[0].Element.ModelType(); mt != aastypes.ModelTypeSubmodelElementList {
				t.Errorf("%s: payload model type %v, want the whole list", s.name, mt)
			}
		}
	}
	if err := p.Err(); err != nil {
		t.Fatalf("engine failed: %v", err)
	}
}
