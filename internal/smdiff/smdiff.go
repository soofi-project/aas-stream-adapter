// Package smdiff compares two states of one submodel at the granularity both
// sources and the bridge report changes at: the element that changed,
// addressed by its idShort path ("SMC_1.Prop_1"), plus everything outside
// submodelElements (idShort, description, semanticId, qualifiers, ...) as one
// unit.
//
// The comparison descends into the children of a SubmodelElementCollection
// (value) and an Entity (statements). Every other element is compared as a
// whole, so a SubmodelElementList, an AnnotatedRelationshipElement or an
// Operation is atomic: any change inside it is a change of that element.
// A list's items have no idShort to key them by, and their positions shift.
//
// The event semantics follow from this:
//   - A changed leaf is reported at its own path, never at its parents.
//   - A created or deleted element is reported once, at its own path; its
//     children are part of it and are not reported on their own.
//   - A container whose own attributes change (description, semanticId,
//     qualifiers, ...) is reported as updated. A change of its children is
//     not a change of the container.
//   - An element whose type changes under the same path is deleted and
//     created.
//
// It is shared by the MongoDB source's pre-image diff and the bridge's SME
// expansion, so a whole-submodel change breaks down into the same element
// events on both backends. The PostgreSQL source reaches the same events
// from the rows the commit wrote, using DescendsModelType for the same rule.
package smdiff

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// childKey returns the JSON key that holds the keyed children of an element
// of the given modelType, or "" when the comparison does not descend into it.
func childKey(modelType string) string {
	switch modelType {
	case "SubmodelElementCollection":
		return "value"
	case "Entity":
		return "statements"
	}
	return ""
}

// Descends reports whether changes inside an element of the given modelType
// (its JSON modelType, which is also its reference key type) are reported at
// the changed child rather than at the element itself. False means the
// element is atomic: a change anywhere inside it is an update of the element.
func Descends(modelType string) bool { return childKey(modelType) != "" }

// DescendsModelType is Descends for the SDK's ModelType.
func DescendsModelType(mt aastypes.ModelType) bool {
	return mt == aastypes.ModelTypeSubmodelElementCollection || mt == aastypes.ModelTypeEntity
}

// node is one element of a snapshot.
type node struct {
	modelType string
	// own is the element's JSON without its children when container is set,
	// else the whole element's JSON. encoding/json sorts map keys, so equal
	// content gives equal bytes.
	own []byte
	// container is set when the element's children are held as nodes of
	// their own; children lists their idShorts in document order.
	container bool
	children  []string
}

// Snapshot is a submodel in comparable form: each element the comparison
// descends to as a node keyed by idShort path, and the submodel without its
// submodelElements as one JSON document.
type Snapshot struct {
	nodes map[string]*node
	// top lists the top-level idShorts in document order.
	top  []string
	rest []byte
}

// Take builds the Snapshot of sm.
//
// A submodel whose top-level elements cannot be keyed unambiguously by
// idShort is refused with an error: a nil element, an element without
// idShort, or two elements with the same idShort. Each case is
// spec-illegal (AASd-117, AASd-022) but possible in stored data, and keying
// it anyway would hide a change of the unkeyable element. The caller falls
// back to a whole-submodel event instead. A container below the top level
// whose children cannot be keyed is held as an atomic element instead, so
// such data costs only the granularity inside that container.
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
	// One jsonization of the whole submodel yields every part: the element
	// list is split off and each element split into nodes. A node is
	// byte-identical to the one SetElement builds from the element jsonized
	// alone (pinned by a test).
	list, _ := m["submodelElements"].([]any)
	delete(m, "submodelElements")
	ids, ok := keyedIDs(list)
	if !ok {
		return nil, fmt.Errorf("smdiff: submodel %s: %s", sm.ID(), unkeyableReason(list))
	}
	snap := &Snapshot{nodes: make(map[string]*node, len(list)), top: ids}
	for i, item := range list {
		if err := snap.add(ids[i], item.(map[string]any)); err != nil {
			return nil, err
		}
	}
	if snap.rest, err = json.Marshal(m); err != nil {
		return nil, fmt.Errorf("smdiff: marshal submodel %s: %w", sm.ID(), err)
	}
	return snap, nil
}

// keyedIDs returns the idShorts of a jsonized element list, in order, and
// whether every entry is an object with a non-empty, unique idShort.
func keyedIDs(list []any) ([]string, bool) {
	ids := make([]string, 0, len(list))
	seen := make(map[string]bool, len(list))
	for _, item := range list {
		obj, ok := item.(map[string]any)
		if !ok {
			return nil, false
		}
		id, _ := obj["idShort"].(string)
		if id == "" || seen[id] {
			return nil, false
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, true
}

// unkeyableReason names why keyedIDs refused list, for Take's error.
func unkeyableReason(list []any) string {
	seen := map[string]bool{}
	for _, item := range list {
		obj, ok := item.(map[string]any)
		if !ok {
			return "nil element"
		}
		id, _ := obj["idShort"].(string)
		if id == "" {
			return "element without idShort"
		}
		if seen[id] {
			return fmt.Sprintf("duplicate element idShort %q", id)
		}
		seen[id] = true
	}
	return "unkeyable elements"
}

// add stores the jsonized element obj and its descendants under path.
func (s *Snapshot) add(path string, obj map[string]any) error {
	mt, _ := obj["modelType"].(string)
	n := &node{modelType: mt}
	key := childKey(mt)
	var children []any
	var ids []string
	descend := false
	if key != "" {
		children, _ = obj[key].([]any)
		ids, descend = keyedIDs(children)
	}
	content := obj
	if descend {
		content = make(map[string]any, len(obj))
		for k, v := range obj {
			if k != key {
				content[k] = v
			}
		}
		n.container, n.children = true, ids
	}
	data, err := json.Marshal(content)
	if err != nil {
		return fmt.Errorf("smdiff: marshal element %s: %w", path, err)
	}
	n.own = data
	s.nodes[path] = n
	if !descend {
		return nil
	}
	for i, c := range children {
		if err := s.add(path+"."+ids[i], c.(map[string]any)); err != nil {
			return err
		}
	}
	return nil
}

// Has reports whether the snapshot holds an element at path.
func (s *Snapshot) Has(path string) bool {
	_, ok := s.nodes[path]
	return ok
}

// Len returns the number of top-level elements held.
func (s *Snapshot) Len() int { return len(s.top) }

// KeyType returns the modelType, which is also the reference key type, of
// the element held at path, or "" when none is held.
func (s *Snapshot) KeyType(path string) string {
	if n, ok := s.nodes[path]; ok {
		return n.modelType
	}
	return ""
}

// AncestorKeyTypes returns the key types of the ancestors of path, outermost
// first, from the elements held; nil when path is top-level or an ancestor
// is not held.
func (s *Snapshot) AncestorKeyTypes(path string) []string {
	anc := ancestors(path)
	if len(anc) == 0 {
		return nil
	}
	out := make([]string, len(anc))
	for i, a := range anc {
		n, ok := s.nodes[a]
		if !ok {
			return nil
		}
		out[i] = n.modelType
	}
	return out
}

// Element decodes the element held at path, with its children, back into an
// SDK element. Nil when the snapshot does not hold it or it no longer
// decodes.
func (s *Snapshot) Element(path string) aastypes.ISubmodelElement {
	m, ok := s.jsonable(path)
	if !ok {
		return nil
	}
	el, err := jsonization.SubmodelElementFromJsonable(m)
	if err != nil {
		return nil
	}
	return el
}

// jsonable reassembles the JSON form of the element at path.
func (s *Snapshot) jsonable(path string) (map[string]any, bool) {
	n, ok := s.nodes[path]
	if !ok {
		return nil, false
	}
	var m map[string]any
	if err := json.Unmarshal(n.own, &m); err != nil {
		return nil, false
	}
	if n.container && len(n.children) > 0 {
		list := make([]any, 0, len(n.children))
		for _, id := range n.children {
			c, ok := s.jsonable(path + "." + id)
			if !ok {
				return nil, false
			}
			list = append(list, c)
		}
		m[childKey(n.modelType)] = list
	}
	return m, true
}

// SetElement stores el at path, replacing the element held there and all of
// its descendants. The last segment of path must be el's idShort, and its
// parent must be held as a container the snapshot descends into (or path is
// top-level). Otherwise the snapshot cannot place el and an error is
// returned; the snapshot is then unchanged. The submodel's non-element part
// is left as it is.
func (s *Snapshot) SetElement(path string, el aastypes.ISubmodelElement) error {
	if el == nil {
		return errors.New("smdiff: nil element")
	}
	id := el.IDShort()
	if id == nil || *id == "" {
		return errors.New("smdiff: element without idShort")
	}
	parent, leaf := splitLast(path)
	if leaf != *id {
		return fmt.Errorf("smdiff: element %q set at path %q", *id, path)
	}
	siblings := &s.top
	if parent != "" {
		p, ok := s.nodes[parent]
		if !ok || !p.container {
			return fmt.Errorf("smdiff: no container held at %q", parent)
		}
		siblings = &p.children
	}
	m, err := jsonization.ToJsonable(el)
	if err != nil {
		return fmt.Errorf("smdiff: jsonize element %s: %w", path, err)
	}
	// Round-trip through JSON so the map holds the same value types as one
	// split from a whole-submodel jsonization.
	raw, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("smdiff: marshal element %s: %w", path, err)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return fmt.Errorf("smdiff: unmarshal element %s: %w", path, err)
	}
	// Build the replacement apart, so a failure leaves the snapshot as it
	// was.
	built := &Snapshot{nodes: map[string]*node{}}
	if err := built.add(path, obj); err != nil {
		return err
	}
	existed := s.Has(path)
	s.dropSubtree(path)
	for p, n := range built.nodes {
		s.nodes[p] = n
	}
	if !existed {
		*siblings = append(*siblings, leaf)
	}
	return nil
}

// DeleteElement drops the element held at path, with its descendants, if
// any.
func (s *Snapshot) DeleteElement(path string) {
	if !s.Has(path) {
		return
	}
	s.dropSubtree(path)
	parent, leaf := splitLast(path)
	siblings := &s.top
	if parent != "" {
		p, ok := s.nodes[parent]
		if !ok {
			return
		}
		siblings = &p.children
	}
	*siblings = removeString(*siblings, leaf)
}

// dropSubtree removes the node at path and every node below it.
func (s *Snapshot) dropSubtree(path string) {
	n, ok := s.nodes[path]
	if !ok {
		return
	}
	delete(s.nodes, path)
	for _, c := range n.children {
		s.dropSubtree(path + "." + c)
	}
}

// Changes is what differs between two snapshots of one submodel. Each list
// holds idShort paths, sorted.
type Changes struct {
	// Deleted holds elements only in the earlier state, Created those only
	// in the later one, Updated those in both whose own content differs. An
	// element below a created or deleted one is never listed: it is part of
	// that change. An element whose type changed is both deleted and
	// created.
	Deleted, Created, Updated []string
	// RestChanged reports that the submodel differs outside its elements.
	RestChanged bool
}

// ElementsChanged reports whether any element differs.
func (c Changes) ElementsChanged() bool {
	return len(c.Deleted)+len(c.Created)+len(c.Updated) > 0
}

// Compare returns what changed from pre to post.
func Compare(pre, post *Snapshot) Changes {
	var c Changes
	compareLevel(pre, post, "", pre.top, post.top, &c)
	sort.Strings(c.Deleted)
	sort.Strings(c.Created)
	sort.Strings(c.Updated)
	c.RestChanged = !bytes.Equal(pre.rest, post.rest)
	return c
}

// compareLevel compares the children preIDs (in pre) and postIDs (in post)
// of the element at parent ("" for the submodel).
func compareLevel(pre, post *Snapshot, parent string, preIDs, postIDs []string, c *Changes) {
	inPost := make(map[string]bool, len(postIDs))
	for _, id := range postIDs {
		inPost[id] = true
	}
	inPre := make(map[string]bool, len(preIDs))
	for _, id := range preIDs {
		inPre[id] = true
		if !inPost[id] {
			c.Deleted = append(c.Deleted, join(parent, id))
		}
	}
	for _, id := range postIDs {
		path := join(parent, id)
		if !inPre[id] {
			c.Created = append(c.Created, path)
			continue
		}
		p, q := pre.nodes[path], post.nodes[path]
		switch {
		case p.modelType != q.modelType:
			c.Deleted = append(c.Deleted, path)
			c.Created = append(c.Created, path)
		case p.container && q.container:
			if !bytes.Equal(p.own, q.own) {
				c.Updated = append(c.Updated, path)
			}
			compareLevel(pre, post, path, p.children, q.children, c)
		case p.container != q.container || !bytes.Equal(p.own, q.own):
			// A container held atomically in one state (its children were
			// unkeyable there) differs as a whole.
			c.Updated = append(c.Updated, path)
		}
	}
}

// FindElement returns the element of sm at the idShort path, descending
// where the comparison does (SubmodelElementCollection, Entity), or nil when
// absent.
func FindElement(sm aastypes.ISubmodel, path string) aastypes.ISubmodelElement {
	if sm == nil || path == "" {
		return nil
	}
	var cur aastypes.ISubmodelElement
	elems := sm.SubmodelElements()
	for _, seg := range strings.Split(path, ".") {
		cur = byIDShort(elems, seg)
		if cur == nil {
			return nil
		}
		elems = children(cur)
	}
	return cur
}

// AncestorKeyTypes returns the reference key types of the ancestors of the
// element at path in sm, outermost first; nil when path is top-level or an
// ancestor is absent.
func AncestorKeyTypes(sm aastypes.ISubmodel, path string) []string {
	segs := strings.Split(path, ".")
	if sm == nil || len(segs) < 2 {
		return nil
	}
	out := make([]string, 0, len(segs)-1)
	elems := sm.SubmodelElements()
	for _, seg := range segs[:len(segs)-1] {
		el := byIDShort(elems, seg)
		if el == nil {
			return nil
		}
		out = append(out, aasref.ElementKeyType(el))
		elems = children(el)
	}
	return out
}

func byIDShort(elems []aastypes.ISubmodelElement, id string) aastypes.ISubmodelElement {
	for _, el := range elems {
		if el == nil {
			continue
		}
		if s := el.IDShort(); s != nil && *s == id {
			return el
		}
	}
	return nil
}

// children returns the children the comparison descends into.
func children(el aastypes.ISubmodelElement) []aastypes.ISubmodelElement {
	if !DescendsModelType(el.ModelType()) {
		return nil
	}
	switch v := el.(type) {
	case aastypes.IEntity:
		return v.Statements()
	case aastypes.ISubmodelElementCollection:
		return v.Value()
	}
	return nil
}

// ancestors returns the ancestor paths of path, outermost first.
func ancestors(path string) []string {
	var out []string
	for i := 0; i < len(path); i++ {
		if path[i] == '.' {
			out = append(out, path[:i])
		}
	}
	return out
}

func splitLast(path string) (parent, leaf string) {
	if i := strings.LastIndexByte(path, '.'); i >= 0 {
		return path[:i], path[i+1:]
	}
	return "", path
}

func join(parent, id string) string {
	if parent == "" {
		return id
	}
	return parent + "." + id
}

func removeString(list []string, s string) []string {
	for i, v := range list {
		if v == s {
			return append(list[:i:i], list[i+1:]...)
		}
	}
	return list
}
