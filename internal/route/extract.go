// Package route hosts the BasicEventElement routing infrastructure: the
// observed-path index built from scanner results and kept current from the
// change stream, and — later — the Router implementations that consult
// it (see the development notes "Architecture & Project Split").
package route

import (
	"fmt"
	"strings"

	"github.com/FriedJannik/aas-go-sdk/stringification"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// DiscoverFromSubmodel returns one DiscoveredEventElement per
// BasicEventElement in sm: at top level and nested in
// SubmodelElementCollections, SubmodelElementLists and Entity statements.
// BEEs inside Operation variables are not discovered. No source path finds
// them: PostgreSQL stores Operation variables as JSONB, so such a BEE has no
// basic_event_element row for the startup scan to read.
//
// This is the stream-side counterpart of the MongoDB scanner's Go-side tree
// walk (walkBasicEventElements). Both descend the same containers so the
// startup scan and the live change stream agree on which BEEs exist.
//
// The field mapping mirrors the scanners' map-based extraction
// (internal/aasref, elementToDiscovered): the element's own semanticId feeds
// SemanticID, or, for a direct child of a SubmodelElementList without one,
// the list's semanticIdListElement (AASd-115); the observed reference feeds ObservedIDShortPath, ObservedKeys
// and ObservedSemanticID. The walk tracks each element's own idShort path
// (AASd-128 brackets for SML children) and typed key chain to fill
// EventElementIDShortPath and EventElementKeys.
func DiscoverFromSubmodel(sm aastypes.ISubmodel) []scanner.DiscoveredEventElement {
	if sm == nil {
		return nil
	}
	var out []scanner.DiscoveredEventElement
	walkElements(sm.SubmodelElements(), "", nil, func(path string, keys []aasref.Key, bee aastypes.IBasicEventElement, listSemanticID aastypes.IReference) {
		d := discoveredFromBEE(sm.ID(), bee, listSemanticID)
		d.EventElementIDShortPath = path
		d.EventElementKeys = keys
		out = append(out, d)
	})
	return out
}

// beeVisitor receives each BasicEventElement with its idShort path, its
// typed key chain (one key per level below the Submodel) and, when the BEE is
// a direct child of a SubmodelElementList, that list's semanticIdListElement
// (nil otherwise).
type beeVisitor func(path string, keys []aasref.Key, bee aastypes.IBasicEventElement, listSemanticID aastypes.IReference)

// walkElements descends the SubmodelElement tree, tracking each element's
// idShort path and typed key chain, and calls visit for every
// BasicEventElement found. Containers descended into:
// SubmodelElementCollection (Value), SubmodelElementList (Value, children
// addressed as "parent[i]" and keyed by their position per AASd-128) and
// Entity (Statements).
func walkElements(elems []aastypes.ISubmodelElement, prefix string, prefixKeys []aasref.Key, visit beeVisitor) {
	for _, el := range elems {
		if el == nil {
			continue
		}
		path := prefix
		keys := prefixKeys
		if id := el.IDShort(); id != nil && *id != "" {
			if prefix == "" {
				path = *id
			} else {
				path = prefix + "." + *id
			}
			keys = appendKey(prefixKeys, aasref.Key{Type: aasref.ElementKeyType(el), Value: *id})
		}
		descendElement(el, path, keys, nil, visit)
	}
}

// appendKey returns prefix + k in a fresh slice, so sibling branches never
// share (and overwrite) one backing array.
func appendKey(prefix []aasref.Key, k aasref.Key) []aasref.Key {
	out := make([]aasref.Key, len(prefix), len(prefix)+1)
	copy(out, prefix)
	return append(out, k)
}

// descendElement dispatches one element at its resolved path: BEEs are
// visited, containers are recursed into. listSemanticID is the
// semanticIdListElement of the list el is a direct child of (nil when el is
// not a list item): AASd-115 applies it to a first-level child only, so it is
// never passed further down.
func descendElement(el aastypes.ISubmodelElement, path string, keys []aasref.Key, listSemanticID aastypes.IReference, visit beeVisitor) {
	// ISubmodelElementList is checked before ISubmodelElementCollection: both
	// interfaces are structurally satisfied by an SML, and list children need
	// index-bracket paths instead of idShort segments.
	switch v := el.(type) {
	case aastypes.IBasicEventElement:
		visit(path, keys, v, listSemanticID)
	case aastypes.ISubmodelElementList:
		for i, child := range v.Value() {
			if child == nil {
				continue
			}
			idx := fmt.Sprintf("%d", i)
			descendElement(child, fmt.Sprintf("%s[%d]", path, i),
				appendKey(keys, aasref.Key{Type: aasref.ElementKeyType(child), Value: idx}), v.SemanticIDListElement(), visit)
		}
	case aastypes.ISubmodelElementCollection:
		walkElements(v.Value(), path, keys, visit)
	case aastypes.IEntity:
		walkElements(v.Statements(), path, keys, visit)
	}
}

// discoveredFromBEE converts a BasicEventElement into a
// DiscoveredEventElement, the aastypes counterpart of the scanners'
// elementToDiscovered. listSemanticID is the semanticIdListElement of the
// list bee is a direct child of, nil otherwise.
func discoveredFromBEE(submodelID string, bee aastypes.IBasicEventElement, listSemanticID aastypes.IReference) scanner.DiscoveredEventElement {
	d := scanner.DiscoveredEventElement{
		SubmodelID: submodelID,
	}

	if topic := bee.MessageTopic(); topic != nil {
		d.MessageTopic = *topic
	}
	d.MessageBroker = aasref.ReferenceKeyFromSDK(bee.MessageBroker())
	// AASd-115: a list item without a semanticId of its own has the list's
	// semanticIdListElement. AASd-107 makes an own one equal to it, so the
	// own one wins without a conflict.
	sem := bee.SemanticID()
	if sem == nil {
		sem = listSemanticID
	}
	d.SemanticID = aasref.ReferenceJSON(sem)
	if dir, ok := stringification.DirectionToString(bee.Direction()); ok {
		d.Direction = scanner.DirectionLiteral(dir)
	}
	if st, ok := stringification.StateOfEventToString(bee.State()); ok {
		d.State = scanner.StateLiteral(st)
	}

	if observed := bee.Observed(); observed != nil {
		target := observedTarget(observed)
		d.ObservedKind = target.Kind
		d.ObservedTargetID = target.TargetID
		d.ObservedIDShortPath = target.Path
		d.ObservedKeys = aasref.ReferenceKeys(aasref.ReferenceJSON(observed))
		d.ObservedSemanticID = aasref.ReferenceJSON(observed.ReferredSemanticID())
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
