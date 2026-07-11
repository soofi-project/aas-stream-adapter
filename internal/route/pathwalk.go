package route

import (
	"strconv"
	"strings"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
)

// pathRelation classifies where a change path lies relative to an observed
// path — the left column of the SPEC's case matrix
// (SPEC-observable-perspective-eventing.md, "Fallmatrix").
type pathRelation int

const (
	// relExact: the change hit the observed element itself (cases 1–3).
	relExact pathRelation = iota
	// relChangeAbove: the change hit a parent/ancestor of the observed
	// element (cases 7–11). The submodel-level change path "" is above every
	// non-empty observed path.
	relChangeAbove
	// relChangeBelow: the change hit a child/descendant of the observed
	// element (cases 4–6).
	relChangeBelow
	// relUnrelated: the change is in a foreign branch (case 12).
	relUnrelated
)

// relate classifies changePath relative to observedPath, segment-aware via
// ancestorPaths — a naive string prefix would wrongly relate "SMC_1" to
// "SMC_10.P".
func relate(changePath, observedPath string) pathRelation {
	if changePath == observedPath {
		return relExact
	}
	for _, anc := range ancestorPaths(observedPath) {
		if anc == changePath {
			return relChangeAbove
		}
	}
	for _, anc := range ancestorPaths(changePath) {
		if anc == observedPath {
			return relChangeBelow
		}
	}
	return relUnrelated
}

// splitPathSegments splits an AASd-128 idShort path into its segments, with
// SubmodelElementList index brackets as segments of their own:
// "A.B[0].C" → ["A", "B", "[0]", "C"].
func splitPathSegments(path string) []string {
	if path == "" {
		return nil
	}
	var segs []string
	var cur strings.Builder
	for i := 0; i < len(path); i++ {
		switch c := path[i]; c {
		case '.':
			if cur.Len() > 0 {
				segs = append(segs, cur.String())
				cur.Reset()
			}
		case '[':
			if cur.Len() > 0 {
				segs = append(segs, cur.String())
				cur.Reset()
			}
			cur.WriteByte(c)
		case ']':
			cur.WriteByte(c)
			segs = append(segs, cur.String())
			cur.Reset()
		default:
			cur.WriteByte(c)
		}
	}
	if cur.Len() > 0 {
		segs = append(segs, cur.String())
	}
	return segs
}

// relativePath returns the part of observedPath below changePath, for
// resolving the observable inside a changed element's post-image. ok is false
// when changePath is not an ancestor of observedPath. The empty changePath
// (whole submodel) is above everything: the relative path is observedPath.
func relativePath(observedPath, changePath string) (string, bool) {
	if changePath == "" {
		return observedPath, true
	}
	if relate(changePath, observedPath) != relChangeAbove {
		return "", false
	}
	// relChangeAbove guarantees changePath is a segment-aligned prefix.
	rest := strings.TrimPrefix(observedPath[len(changePath):], ".")
	return rest, true
}

// findElementAtPath resolves relPath against the element tree rooted at elems,
// descending SubmodelElementCollection (Value), SubmodelElementList (Value,
// "[i]" segments), Entity (Statements) and AnnotatedRelationshipElement
// (Annotations). It returns nil when any segment is missing — the existence
// check of matrix cases 7–10. An empty relPath addresses no element.
func findElementAtPath(elems []aastypes.ISubmodelElement, relPath string) aastypes.ISubmodelElement {
	return walkSegments(nil, elems, splitPathSegments(relPath))
}

// findElementBelow resolves relPath against the subtree rooted at root — used
// when the post-image is a single changed element rather than a whole
// submodel. A relPath starting with an "[i]" segment indexes into root itself
// (root is the changed SubmodelElementList).
func findElementBelow(root aastypes.ISubmodelElement, relPath string) aastypes.ISubmodelElement {
	segs := splitPathSegments(relPath)
	if len(segs) == 0 || root == nil {
		return nil
	}
	return walkSegments(root, childElements(root), segs)
}

// walkSegments descends the segment list from (current, its children elems).
func walkSegments(current aastypes.ISubmodelElement, elems []aastypes.ISubmodelElement, segs []string) aastypes.ISubmodelElement {
	if len(segs) == 0 {
		return nil
	}
	for _, seg := range segs {
		if strings.HasPrefix(seg, "[") {
			sml, ok := current.(aastypes.ISubmodelElementList)
			if !ok {
				return nil
			}
			idx, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(seg, "["), "]"))
			vals := sml.Value()
			if err != nil || idx < 0 || idx >= len(vals) {
				return nil
			}
			current = vals[idx]
		} else {
			var found aastypes.ISubmodelElement
			for _, el := range elems {
				if el == nil {
					continue
				}
				if id := el.IDShort(); id != nil && *id == seg {
					found = el
					break
				}
			}
			if found == nil {
				return nil
			}
			current = found
		}
		elems = childElements(current)
	}
	return current
}

// childElements returns the named children of a container element, nil for
// leaves. ISubmodelElementList is checked before ISubmodelElementCollection
// (an SML structurally satisfies the SMC interface, cf. descendElement).
func childElements(el aastypes.ISubmodelElement) []aastypes.ISubmodelElement {
	switch v := el.(type) {
	case aastypes.ISubmodelElementList:
		return v.Value()
	case aastypes.ISubmodelElementCollection:
		return v.Value()
	case aastypes.IEntity:
		return v.Statements()
	case aastypes.IAnnotatedRelationshipElement:
		anns := v.Annotations()
		out := make([]aastypes.ISubmodelElement, 0, len(anns))
		for _, a := range anns {
			out = append(out, a)
		}
		return out
	}
	return nil
}
