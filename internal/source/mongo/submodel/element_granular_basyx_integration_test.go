//go:build integration

package submodel

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// TestElementGranularNestingOnBasyxJava is the MongoDB twin of the
// PostgreSQL source's TestElementGranularNestingOnBasyxGo: the same writes
// against BaSyx Java, the same events (#333). A change inside a collection or
// entity is reported at the changed element, typed below every container;
// any change inside a list, its items being collections too, is one update
// of the list; an empty collection's first child is a create of the child; a
// collection replaced by a list is delete plus create.
func TestElementGranularNestingOnBasyxJava(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	b := startBasyxJava(ctx, t)
	api := b.api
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
	if err := api.CreateSubmodel(map[string]any{
		"modelType": "Submodel", "id": sm, "idShort": "Nesting",
		"submodelElements": []any{
			smc("Outer", smc("Inner", itest.GoProperty("Pv", "1"))),
			smc("Coll", itest.GoProperty("Xv", "1"), list(item("a"), item("b"))),
			map[string]any{"modelType": "Entity", "idShort": "Ent", "entityType": "SelfManagedEntity",
				"globalAssetId": "urn:asset:e", "statements": []any{itest.GoProperty("St", "1")}},
		},
	}); err != nil {
		t.Fatalf("create submodel: %v", err)
	}

	src, err := New(ctx, Config{URI: b.uri, DatabaseName: itest.BasyxDatabase, CollectionName: itest.BasyxSubmodelCollection})
	if err != nil {
		t.Fatalf("submodel source: %v", err)
	}
	t.Cleanup(func() { _ = src.Close() })
	items, err := src.Start(ctx, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Warm the live tail: patch until a write of ours comes through.
	n := 0
	itest.Eventually(t, 60*time.Second, func() error {
		n++
		v := fmt.Sprintf("warm-%d", n)
		if err := api.PatchValue(sm, "Coll.Xv", v); err != nil {
			return err
		}
		if _, ok := nextEvent(items, 3*time.Second, func(ev *event.SubmodelEvent) bool {
			return ev.SubmodelID == sm && ev.ElementIDShortPath == "Coll.Xv"
		}); !ok {
			return fmt.Errorf("warmup %s not seen", v)
		}
		return nil
	})
	// Drain what the warmup left behind.
	for {
		if _, ok := nextEvent(items, 2*time.Second, func(*event.SubmodelEvent) bool { return true }); !ok {
			break
		}
	}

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
		if err := s.write(); err != nil {
			t.Fatalf("%s: %v", s.name, err)
		}
		var got []*event.SubmodelEvent
		for len(got) < len(s.want) {
			ev, ok := nextEvent(items, 30*time.Second, func(ev *event.SubmodelEvent) bool { return submodelIDOf(ev) == sm })
			if !ok {
				break
			}
			got = append(got, ev)
		}
		// Nothing more may follow for this write.
		if ev, ok := nextEvent(items, 2*time.Second, func(ev *event.SubmodelEvent) bool { return submodelIDOf(ev) == sm }); ok {
			got = append(got, ev)
		}
		var desc []string
		for _, ev := range got {
			desc = append(desc, ev.Type.String()+" "+ev.ElementIDShortPath+" ["+strings.Join(ev.AncestorKeyTypes, ",")+"]")
		}
		if !slices.Equal(desc, s.want) {
			t.Fatalf("%s: events %v, want %v", s.name, desc, s.want)
		}
		for _, ev := range got {
			if ev.Type != event.SmeDeleted && ev.Element == nil {
				t.Errorf("%s: %s %s carries no element", s.name, ev.Type, ev.ElementIDShortPath)
			}
		}
		if s.name == "collection inside a list item" {
			if mt := got[0].Element.ModelType(); mt != aastypes.ModelTypeSubmodelElementList {
				t.Errorf("%s: payload model type %v, want the whole list", s.name, mt)
			}
		}
	}
}
