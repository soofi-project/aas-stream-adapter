// Package route hosts the BasicEventElement routing infrastructure: the
// observed-path index built from scanner results and kept current from the
// change stream (#39), and — later — the Router implementations that consult
// it (see the development notes "Architecture & Project Split").
package route

import (
	"strings"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// DiscoverFromSubmodel returns one DiscoveredEventElement per
// BasicEventElement found anywhere in sm, including elements nested in
// SubmodelElementCollections/-Lists (Descend traverses the full tree).
//
// This is the stream-side counterpart of the MongoDB scanner's Go-side tree
// walk (walkBasicEventElements); both descend the full SME tree so the startup
// scan and the live change stream agree on which BEEs exist (#101).
//
// The field mapping mirrors the scanners' map-based extraction
// (internal/aasref, elementToDiscovered): the element's own semanticId feeds
// ObservableSemanticID, the observed reference feeds ObservedIDShortPath and
// ObservedSemanticID.
func DiscoverFromSubmodel(sm aastypes.ISubmodel) []scanner.DiscoveredEventElement {
	if sm == nil {
		return nil
	}
	var out []scanner.DiscoveredEventElement
	sm.Descend(func(c aastypes.IClass) bool {
		if bee, ok := c.(aastypes.IBasicEventElement); ok {
			out = append(out, discoveredFromBEE(sm.ID(), bee))
		}
		return false
	})
	return out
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
		d.ObservedIDShortPath = observedPath(observed)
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
