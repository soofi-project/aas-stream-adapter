package submodel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// registrationsChanged reports whether a differential change from pre to post
// adds, removes or changes a BasicEventElement, that is, whether it may change
// the route index's registrations (mirror.StreamItem.ChangesRegistrations).
//
// Only the top-level elements the diff reported as changed are inspected,
// each in its pre and post form: an unchanged element cannot hold a changed
// BasicEventElement. Inside them it walks collections, lists and entities,
// the containers route.DiscoverFromSubmodel discovers BasicEventElements in,
// and compares the BasicEventElements by relative path and JSON. A write to a
// property next to a BasicEventElement therefore does not count. A
// BasicEventElement that cannot be serialised counts as changed, so an error
// errs on the side of holding the commit.
func registrationsChanged(pre, post aastypes.ISubmodel, events []event.Event) bool {
	seen := map[string]bool{}
	for _, ev := range events {
		sme, ok := ev.(*event.SubmodelEvent)
		if !ok || sme.ElementIDShortPath == "" || seen[sme.ElementIDShortPath] {
			continue
		}
		root := sme.ElementIDShortPath
		seen[root] = true
		before, errBefore := basicEventElements(findElement(pre, root))
		after, errAfter := basicEventElements(findElement(post, root))
		if errBefore != nil || errAfter != nil || !sameElements(before, after) {
			return true
		}
	}
	return false
}

// basicEventElements returns the BasicEventElements at or below el, keyed by
// their path relative to el, as JSON. nil el yields none.
func basicEventElements(el aastypes.ISubmodelElement) (map[string][]byte, error) {
	out := map[string][]byte{}
	var walk func(el aastypes.ISubmodelElement, path string) error
	walk = func(el aastypes.ISubmodelElement, path string) error {
		switch v := el.(type) {
		case nil:
			return nil
		case aastypes.IBasicEventElement:
			m, err := jsonization.ToJsonable(v)
			if err != nil {
				return fmt.Errorf("jsonize BasicEventElement %s: %w", path, err)
			}
			data, err := json.Marshal(m)
			if err != nil {
				return fmt.Errorf("marshal BasicEventElement %s: %w", path, err)
			}
			out[path] = data
		case aastypes.ISubmodelElementCollection:
			for _, child := range v.Value() {
				if err := walk(child, childPath(path, child)); err != nil {
					return err
				}
			}
		case aastypes.ISubmodelElementList:
			for i, child := range v.Value() {
				if err := walk(child, path+"["+strconv.Itoa(i)+"]"); err != nil {
					return err
				}
			}
		case aastypes.IEntity:
			for _, child := range v.Statements() {
				if err := walk(child, childPath(path, child)); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return out, walk(el, "")
}

// childPath appends child's idShort to path.
func childPath(path string, child aastypes.ISubmodelElement) string {
	id := ""
	if child != nil && child.IDShort() != nil {
		id = *child.IDShort()
	}
	if path == "" {
		return id
	}
	return path + "." + id
}

// sameElements reports whether a and b hold the same paths with the same
// JSON.
func sameElements(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		if vb, ok := b[k]; !ok || !bytes.Equal(va, vb) {
			return false
		}
	}
	return true
}
