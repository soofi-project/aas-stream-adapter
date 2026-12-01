// Package smdiff compares two states of one submodel at the granularity both
// sources and the bridge report changes at: its top-level submodel elements,
// keyed by idShort, plus everything outside submodelElements (idShort,
// description, semanticId, qualifiers, ...) as one unit.
//
// It is shared by the MongoDB source's pre-image diff and the bridge's SME
// expansion, so a whole-submodel change breaks down into the same element
// events on both backends.
package smdiff

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// Snapshot is a submodel in comparable form: each top-level element as the
// JSON of the SDK's jsonization, keyed by idShort, and the submodel without
// its submodelElements as one JSON document. encoding/json sorts map keys,
// so equal content gives equal bytes.
type Snapshot struct {
	elements map[string][]byte
	rest     []byte
}

// Take builds the Snapshot of sm.
//
// A submodel whose top-level elements cannot be keyed unambiguously by
// idShort is refused with an error: a nil element, an element without
// idShort, or two elements with the same idShort. Each case is
// spec-illegal (AASd-117, AASd-022) but possible in stored data, and keying
// it anyway would hide a change of the unkeyable element. The caller falls
// back to a whole-submodel event instead.
func Take(sm aastypes.ISubmodel) (*Snapshot, error) {
	if sm == nil {
		return nil, errors.New("smdiff: no submodel")
	}
	elems := sm.SubmodelElements()
	for _, el := range elems {
		// The SDK's jsonization dereferences every element, so a nil one
		// must be caught before it.
		if el == nil {
			return nil, fmt.Errorf("smdiff: submodel %s: nil element", sm.ID())
		}
	}
	m, err := jsonization.ToJsonable(sm)
	if err != nil {
		return nil, fmt.Errorf("smdiff: jsonize submodel %s: %w", sm.ID(), err)
	}
	// One jsonization of the whole submodel yields both parts: the element
	// list is split off and each entry marshalled on its own. An entry is
	// byte-identical to the element jsonized alone (pinned by a test), which
	// SetElement relies on.
	list, _ := m["submodelElements"].([]any)
	delete(m, "submodelElements")
	snap := &Snapshot{elements: make(map[string][]byte, len(list))}
	for _, item := range list {
		obj, _ := item.(map[string]any)
		id, _ := obj["idShort"].(string)
		if id == "" {
			return nil, fmt.Errorf("smdiff: submodel %s: element without idShort", sm.ID())
		}
		if _, dup := snap.elements[id]; dup {
			return nil, fmt.Errorf("smdiff: submodel %s: duplicate element idShort %q", sm.ID(), id)
		}
		data, err := json.Marshal(obj)
		if err != nil {
			return nil, fmt.Errorf("smdiff: marshal element %s: %w", id, err)
		}
		snap.elements[id] = data
	}
	if snap.rest, err = json.Marshal(m); err != nil {
		return nil, fmt.Errorf("smdiff: marshal submodel %s: %w", sm.ID(), err)
	}
	return snap, nil
}

// Has reports whether the snapshot holds a top-level element idShort.
func (s *Snapshot) Has(idShort string) bool {
	_, ok := s.elements[idShort]
	return ok
}

// Len returns the number of top-level elements held.
func (s *Snapshot) Len() int { return len(s.elements) }

// Element decodes the held element idShort back into an SDK element. Nil
// when the snapshot does not hold it or it no longer decodes.
func (s *Snapshot) Element(idShort string) aastypes.ISubmodelElement {
	data, ok := s.elements[idShort]
	if !ok {
		return nil
	}
	var m any
	if err := json.Unmarshal(data, &m); err != nil {
		return nil
	}
	el, err := jsonization.SubmodelElementFromJsonable(m)
	if err != nil {
		return nil
	}
	return el
}

// SetElement stores el under its idShort, replacing a held element of that
// idShort. The submodel's non-element part is left as it is.
func (s *Snapshot) SetElement(el aastypes.ISubmodelElement) error {
	if el == nil {
		return errors.New("smdiff: nil element")
	}
	id := el.IDShort()
	if id == nil || *id == "" {
		return errors.New("smdiff: element without idShort")
	}
	m, err := jsonization.ToJsonable(el)
	if err != nil {
		return fmt.Errorf("smdiff: jsonize element %s: %w", *id, err)
	}
	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("smdiff: marshal element %s: %w", *id, err)
	}
	s.elements[*id] = data
	return nil
}

// DeleteElement drops the held element idShort, if any.
func (s *Snapshot) DeleteElement(idShort string) {
	delete(s.elements, idShort)
}

// Changes is what differs between two snapshots of one submodel. Each list
// is sorted by idShort.
type Changes struct {
	// Deleted holds elements only in the earlier state, Created those only
	// in the later one, Updated those in both whose JSON differs.
	Deleted, Created, Updated []string
	// RestChanged reports that the submodel differs outside its elements.
	RestChanged bool
}

// ElementsChanged reports whether any top-level element differs.
func (c Changes) ElementsChanged() bool {
	return len(c.Deleted)+len(c.Created)+len(c.Updated) > 0
}

// Compare returns what changed from pre to post.
func Compare(pre, post *Snapshot) Changes {
	var c Changes
	for id := range pre.elements {
		if _, ok := post.elements[id]; !ok {
			c.Deleted = append(c.Deleted, id)
		}
	}
	for id, postJSON := range post.elements {
		preJSON, ok := pre.elements[id]
		switch {
		case !ok:
			c.Created = append(c.Created, id)
		case !bytes.Equal(preJSON, postJSON):
			c.Updated = append(c.Updated, id)
		}
	}
	sort.Strings(c.Deleted)
	sort.Strings(c.Created)
	sort.Strings(c.Updated)
	c.RestChanged = !bytes.Equal(pre.rest, post.rest)
	return c
}

// FindElement returns the top-level element of sm with the given idShort, or
// nil when absent.
func FindElement(sm aastypes.ISubmodel, idShort string) aastypes.ISubmodelElement {
	for _, el := range sm.SubmodelElements() {
		if el == nil {
			continue
		}
		if s := el.IDShort(); s != nil && *s == idShort {
			return el
		}
	}
	return nil
}
