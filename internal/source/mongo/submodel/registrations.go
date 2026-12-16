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
// Only the elements the diff reported as changed are inspected, each in its
// pre and post form, at its idShort path: an element the diff did not report
// cannot hold a changed BasicEventElement, since a changed one below it would
// have been reported itself. Inside them it walks collections, lists and entities,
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
// their path relative to el, as JSON. nil el yields none. Every path segment
// carries the element's model type next to its idShort or list index, so a
// container changing type under the same idShort (which changes the
// registration's element keys) also changes the key.
//
// ISubmodelElementList is checked before ISubmodelElementCollection, as in
// route.DiscoverFromSubmodel: a list satisfies the collection interface
// structurally, and its children have no idShort, only a position.
//
// A BasicEventElement that is a direct list item also carries the list's
// semanticIdListElement in its JSON: it is the item's semanticId when the
// item has none (AASd-115), so changing it alone changes the registration.
func basicEventElements(el aastypes.ISubmodelElement) (map[string][]byte, error) {
	out := map[string][]byte{}
	var walk func(el aastypes.ISubmodelElement, path string, listSemanticID aastypes.IReference) error
	walk = func(el aastypes.ISubmodelElement, path string, listSemanticID aastypes.IReference) error {
		switch v := el.(type) {
		case nil:
			return nil
		case aastypes.IBasicEventElement:
			m, err := jsonization.ToJsonable(v)
			if err != nil {
				return fmt.Errorf("jsonize BasicEventElement %s: %w", path, err)
			}
			if listSemanticID != nil {
				sem, err := jsonization.ToJsonable(listSemanticID)
				if err != nil {
					return fmt.Errorf("jsonize semanticIdListElement of %s: %w", path, err)
				}
				m["semanticIdListElement"] = sem
			}
			data, err := json.Marshal(m)
			if err != nil {
				return fmt.Errorf("marshal BasicEventElement %s: %w", path, err)
			}
			out[path] = data
		case aastypes.ISubmodelElementList:
			for i, child := range v.Value() {
				if err := walk(child, segment(path, child, "["+strconv.Itoa(i)+"]"), v.SemanticIDListElement()); err != nil {
					return err
				}
			}
		case aastypes.ISubmodelElementCollection:
			for _, child := range v.Value() {
				if err := walk(child, segment(path, child, idShortOf(child)), nil); err != nil {
					return err
				}
			}
		case aastypes.IEntity:
			for _, child := range v.Statements() {
				if err := walk(child, segment(path, child, idShortOf(child)), nil); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if el == nil {
		return out, nil
	}
	return out, walk(el, segment("", el, ""), nil)
}

// segment appends child's step to path: its model type and name (an idShort
// or a list index).
func segment(path string, child aastypes.ISubmodelElement, name string) string {
	typ := ""
	if child != nil {
		typ = strconv.Itoa(int(child.ModelType()))
	}
	return path + "/" + typ + ":" + name
}

// idShortOf is child's idShort, "" without one.
func idShortOf(child aastypes.ISubmodelElement) string {
	if child != nil && child.IDShort() != nil {
		return *child.IDShort()
	}
	return ""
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
