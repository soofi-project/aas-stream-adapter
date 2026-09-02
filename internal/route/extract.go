// Package route hosts the BasicEventElement routing infrastructure: the
// observed-path index built from scanner results and kept current from the
// change stream, and — later — the Router implementations that consult
// it (see the development notes "Architecture & Project Split").
package route

import (
	"fmt"
	"strings"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// DiscoverFromSubmodel returns one DiscoveredEventElement per
// BasicEventElement found anywhere in sm, including elements nested in
// SubmodelElementCollections/-Lists (Descend traverses the full tree).
//
// This is the stream-side counterpart of the MongoDB scanner's Go-side tree
// walk (walkBasicEventElements); both descend the full SME tree so the startup
// scan and the live change stream agree on which BEEs exist.
//
// The field mapping mirrors the scanners' map-based extraction
// (internal/aasref, elementToDiscovered): the element's own semanticId feeds
// ObservableSemanticID, the observed reference feeds ObservedIDShortPath and
// ObservedSemanticID. The walk tracks each element's own idShort path
// (AASd-128 brackets for SML children) to fill EventElementIDShortPath.
func DiscoverFromSubmodel(sm aastypes.ISubmodel) []scanner.DiscoveredEventElement {
	if sm == nil {
		return nil
	}
	var out []scanner.DiscoveredEventElement
	walkElements(sm.SubmodelElements(), "", func(path string, bee aastypes.IBasicEventElement) {
		d := discoveredFromBEE(sm.ID(), bee)
		d.EventElementIDShortPath = path
		out = append(out, d)
	})
	return out
}

// walkElements descends the SubmodelElement tree, tracking each element's
// idShort path, and calls visit for every BasicEventElement found. Containers
// descended into: SubmodelElementCollection (Value), SubmodelElementList
// (Value, children addressed as "parent[i]" per AASd-128) and Entity
// (Statements).
func walkElements(elems []aastypes.ISubmodelElement, prefix string, visit func(string, aastypes.IBasicEventElement)) {
	for _, el := range elems {
		if el == nil {
			continue
		}
		path := prefix
		if id := el.IDShort(); id != nil && *id != "" {
			if prefix == "" {
				path = *id
			} else {
				path = prefix + "." + *id
			}
		}
		descendElement(el, path, visit)
	}
}

// descendElement dispatches one element at its resolved path: BEEs are
// visited, containers are recursed into.
func descendElement(el aastypes.ISubmodelElement, path string, visit func(string, aastypes.IBasicEventElement)) {
	// ISubmodelElementList is checked before ISubmodelElementCollection: both
	// interfaces are structurally satisfied by an SML, and list children need
	// index-bracket paths instead of idShort segments.
	switch v := el.(type) {
	case aastypes.IBasicEventElement:
		visit(path, v)
	case aastypes.ISubmodelElementList:
		for i, child := range v.Value() {
			if child == nil {
				continue
			}
			descendElement(child, fmt.Sprintf("%s[%d]", path, i), visit)
		}
	case aastypes.ISubmodelElementCollection:
		walkElements(v.Value(), path, visit)
	case aastypes.IEntity:
		walkElements(v.Statements(), path, visit)
	}
}

// discoveredFromBEE converts a BasicEventElement into a
// DiscoveredEventElement, the aastypes counterpart of the scanners'
// elementToDiscovered.
func discoveredFromBEE(submodelID string, bee aastypes.IBasicEventElement) scanner.DiscoveredEventElement {
	d := scanner.DiscoveredEventElement{
		SubmodelID: submodelID,
	}

	if topic := bee.MessageTopic(); topic != nil {
		d.MessageTopic = *topic
	}
	d.MessageBroker = referenceID(bee.MessageBroker())

	if semID := referenceID(bee.SemanticID()); semID != "" {
		d.ObservableSemanticID = &semID
	}

	if observed := bee.Observed(); observed != nil {
		target := observedTarget(observed)
		d.ObservedKind = target.Kind
		d.ObservedTargetID = target.TargetID
		d.ObservedIDShortPath = target.Path
		if semID := referenceID(observed.ReferredSemanticID()); semID != "" {
			d.ObservedSemanticID = &semID
		}
	}

	return d
}

// observedPath returns the idShort path of a reference, skipping
// Submodel-level keys. Elements inside a SubmodelElementList use [index]
// notation (AASd-128). Counterpart of aasref.ExtractObservedPath.
func observedPath(ref aastypes.IReference) string {
	var b strings.Builder
	nextIsListIndex := false
	first := true
	for _, key := range ref.Keys() {
		kt := key.Type()
		if kt == aastypes.KeyTypesSubmodel {
			continue
		}
		val := key.Value()
		if val == "" {
			continue
		}
		if nextIsListIndex {
			b.WriteString("[")
			b.WriteString(val)
			b.WriteString("]")
			nextIsListIndex = false
		} else {
			if !first {
				b.WriteString(".")
			}
			b.WriteString(val)
		}
		first = false
		if kt == aastypes.KeyTypesSubmodelElementList {
			nextIsListIndex = true
		}
	}
	return b.String()
}

// observedTarget is the counterpart of aasref.ExtractObservedTarget,
// operating on the typed SDK's aastypes.IReference instead of
// map[string]any. Used by discoveredFromBEE, the live-stream-side BEE
// re-extraction route.Maintainer runs on every submodel change.
func observedTarget(ref aastypes.IReference) aasref.ObservedTarget {
	if ref == nil {
		return aasref.ObservedTarget{}
	}
	keys := ref.Keys()
	if len(keys) == 0 {
		return aasref.ObservedTarget{}
	}
	first := keys[0]
	targetID := first.Value()
	switch first.Type() {
	case aastypes.KeyTypesAssetAdministrationShell:
		return aasref.ObservedTarget{Kind: "AssetAdministrationShell", TargetID: targetID}
	case aastypes.KeyTypesConceptDescription:
		return aasref.ObservedTarget{Kind: "ConceptDescription", TargetID: targetID}
	case aastypes.KeyTypesSubmodel:
		path := observedPath(ref)
		kind := "Submodel"
		if path != "" {
			kind = "SubmodelElement"
		}
		return aasref.ObservedTarget{Kind: kind, TargetID: targetID, Path: path}
	default:
		return aasref.ObservedTarget{}
	}
}

// referenceID serialises a reference to a single-string identifier: the first
// GlobalReference key's value if present, otherwise all key values joined
// with "/". Empty for a nil reference. Counterpart of
// aasref.ExtractReferenceID.
func referenceID(ref aastypes.IReference) string {
	if ref == nil {
		return ""
	}
	keys := ref.Keys()
	for _, key := range keys {
		if key.Type() == aastypes.KeyTypesGlobalReference {
			return key.Value()
		}
	}
	vals := make([]string, 0, len(keys))
	for _, key := range keys {
		vals = append(vals, key.Value())
	}
	return strings.Join(vals, "/")
}
