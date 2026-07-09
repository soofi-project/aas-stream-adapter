// Package basyx implements mirror.Publisher for the IN-mirror apply side: it
// decodes each received IDTAEventPayload (change type, entity type, id,
// payload) and issues the matching BaSyx AAS REST call — the inverse of
// event.ToIDTAPayload. It is driven by mirror.Run behind the Kafka/NATS IN
// consumers (#79); wiring into cmd happens in #83.
package basyx

import (
	"encoding/base64"
	"net/url"
	"strings"
)

// Collection path prefixes of the BaSyx AAS repository API.
const (
	ShellsCollection              = "/shells"
	SubmodelsCollection           = "/submodels"
	ConceptDescriptionsCollection = "/concept-descriptions"
)

// EncodeID base64url-encodes an AAS identifier for use as a path segment, as
// required by the AAS Part 2 HTTP API (padded URL-safe base64).
func EncodeID(id string) string {
	return base64.URLEncoding.EncodeToString([]byte(id))
}

// ShellPath returns the resource path of the AAS with the given identifier.
func ShellPath(id string) string {
	return ShellsCollection + "/" + EncodeID(id)
}

// SubmodelPath returns the resource path of the Submodel with the given
// identifier.
func SubmodelPath(id string) string {
	return SubmodelsCollection + "/" + EncodeID(id)
}

// ConceptDescriptionPath returns the resource path of the ConceptDescription
// with the given identifier.
func ConceptDescriptionPath(id string) string {
	return ConceptDescriptionsCollection + "/" + EncodeID(id)
}

// SubmodelElementPath returns the resource path of the SubmodelElement
// addressed by idShortPath inside the Submodel smID. The idShortPath uses the
// AASd-128 notation (dot-separated idShorts, [index] for list elements): the
// dots and brackets stay literal, everything else in a segment is
// percent-escaped.
func SubmodelElementPath(smID, idShortPath string) string {
	segments := strings.Split(idShortPath, ".")
	for i, seg := range segments {
		seg = url.PathEscape(seg)
		// url.PathEscape encodes the AASd-128 list-index brackets; restore them.
		seg = strings.ReplaceAll(seg, "%5B", "[")
		seg = strings.ReplaceAll(seg, "%5D", "]")
		segments[i] = seg
	}
	return SubmodelPath(smID) + "/submodel-elements/" + strings.Join(segments, ".")
}
