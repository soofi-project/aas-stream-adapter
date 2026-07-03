// Package aasref provides helpers for extracting data from AAS Reference
// maps (JSON-unmarshalled map[string]any). Shared across backend scanners.
package aasref

import "strings"

// ExtractObservedPath reads the AAS Reference's keys and returns the idShort
// path (key values joined by "."), skipping the Submodel-level key.
func ExtractObservedPath(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok {
		return ""
	}
	var parts []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		val, _ := key["value"].(string)
		if val == "" {
			continue
		}
		if keyType, _ := key["type"].(string); keyType == "Submodel" {
			continue
		}
		parts = append(parts, val)
	}
	return strings.Join(parts, ".")
}

// ExtractReferenceID serialises an AAS Reference map to a single-string
// identifier. If the reference has a GlobalReference-type key, that key's
// value is returned; otherwise the entire keys array is joined with "/".
func ExtractReferenceID(ref map[string]any) string {
	rawKeys, ok := ref["keys"].([]any)
	if !ok || len(rawKeys) == 0 {
		return ""
	}
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		kt, _ := key["type"].(string)
		if kt == "GlobalReference" {
			if v, ok := key["value"].(string); ok {
				return v
			}
		}
	}
	var vals []string
	for _, rk := range rawKeys {
		key, ok := rk.(map[string]any)
		if !ok {
			continue
		}
		if v, ok := key["value"].(string); ok {
			vals = append(vals, v)
		}
	}
	return strings.Join(vals, "/")
}

// ExtractReferenceSemanticID reads the referredSemanticId from a Reference map.
func ExtractReferenceSemanticID(ref map[string]any) string {
	semID, ok := ref["referredSemanticId"].(map[string]any)
	if !ok {
		return ""
	}
	return ExtractReferenceID(semID)
}

// ExtractSemanticID reads the semanticId from an AAS element map.
func ExtractSemanticID(elem map[string]any) string {
	semID, ok := elem["semanticId"].(map[string]any)
	if !ok {
		return ""
	}
	return ExtractReferenceID(semID)
}
