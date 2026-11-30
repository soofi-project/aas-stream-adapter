// Package scanner defines the BasicEventElementScanner interface that all
// database-backend scanner implementations must satisfy. Each backend
// (MongoDB, PostgreSQL) provides its own implementation that discovers
// BasicEventElements and returns a resume token for continuing the change
// stream from the exact snapshot point.
package scanner

import (
	"context"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// BasicEventElementScanner discovers all BasicEventElements from a database
// backend at startup, returning a snapshot and an opaque resume token. The
// token marks the database position at the time of the scan so the caller can
// open a change stream from exactly that point, avoiding event loss or
// duplication between the scan and the live stream.
type BasicEventElementScanner interface {
	// Scan returns every BasicEventElement found in the database and a resume
	// token representing the database position at scan time.
	//
	// The caller must apply the discovered elements before processing any
	// change stream events that follow the resume token. Otherwise a
	// BasicEventElement created between the scan and the stream start could be
	// missed.
	Scan(ctx context.Context) ([]DiscoveredEventElement, ResumeToken, error)
}

// CommitIDCapturer is an optional extension of BasicEventElementScanner for
// scanners that can report the commit position their most recent Scan
// reflects, in the same commit ID format as the matching source's
// StreamItem.CommitID (see mongo/cdc, postgres/cdc CommitIDFromClusterTime /
// CommitIDFromLSN).
//
// route.Maintainer uses it to seed its Applied watermark right after a scan
// completes: without a seed, a Pipeline event whose commit predates the scan
// would otherwise block until the Maintainer's own stream replays that exact
// commit, which it never will on an idle collection — the scan already
// reflects it. LastScanCommitID returns "" when no scan has completed yet or
// the backend cannot determine the position, in which case the caller must
// not treat the watermark as seeded.
type CommitIDCapturer interface {
	LastScanCommitID() string
}

// DiscoveredEventElement carries the relevant fields of a BasicEventElement
// that the router needs to make subscription decisions.
//
// Its slices and maps (ObservedKeys, EventElementKeys, SemanticID,
// ObservedSemanticID) are shared: the route index hands the same values to
// every event it emits for the registration, without copying. Treat them as
// immutable -- a consumer that changes one in place would corrupt the index
// and race with other destinations.
type DiscoveredEventElement struct {
	// SubmodelID is the identifier of the Submodel that contains this
	// BasicEventElement.
	SubmodelID string

	// ObservedIDShortPath is the idShort path from the Submodel root to the
	// observed element within the Submodel, as specified by the
	// BasicEventElement's "observed" reference. Example: "SMC_1.Property_1".
	ObservedIDShortPath string

	// ObservedKind names the kind of entity ObservedTargetID identifies:
	// "AssetAdministrationShell", "Submodel", or "SubmodelElement". Empty when
	// the observed reference is malformed or of an unsupported shape.
	ObservedKind string

	// ObservedTargetID is the identifier of the entity the observed reference
	// actually names (the AAS's own id, or the Submodel's own id) -- read from
	// the reference itself, independent of SubmodelID (which is always where
	// the BasicEventElement lives, not where it observes). The router
	// currently only matches -- and, under the observable perspective, only
	// translates -- registrations with ObservedKind "Submodel" or
	// "SubmodelElement", for which ObservedTargetID equals SubmodelID
	// (intra-submodel observation). ObservedKind "" (malformed/unsupported)
	// and "AssetAdministrationShell" are resolved into ObservedTargetID but
	// are not yet routable: ObservedTargetID then differs from SubmodelID (or
	// names an AAS, not a Submodel, at all). Cross-submodel/AAS-level matching
	// is not yet implemented.
	ObservedTargetID string

	// ObservedKeys are the keys of the BasicEventElement's "observed"
	// reference exactly as the model author wrote them (one key per level,
	// concrete key types). The observable perspective emits them as the
	// event's observableReference. Nil when the reference carries no keys.
	ObservedKeys []aasref.Key

	// ObservedSemanticID is the referredSemanticId of the BasicEventElement's
	// "observed" reference, as a canonical Reference map. Nil when absent.
	// The observable perspective falls back to it for observableSemanticId
	// when the observable's own state is not at hand (deletes).
	ObservedSemanticID map[string]any

	// MessageTopic is the value of the BasicEventElement's "messageTopic"
	// attribute, specifying the topic to which events about the observed
	// element should be published.
	MessageTopic string

	// MessageBroker identifies the BasicEventElement's "messageBroker"
	// Reference by its canonical key (aasref.ReferenceKey): reference type
	// plus every key's type and value, identical on all discovery paths and
	// backends. A sink entry configured with the same Reference has the same
	// key. "" when the BEE names no broker.
	MessageBroker string

	// SemanticID is the BasicEventElement's own semanticId, as a canonical
	// Reference map; nil when the BEE has none. It is copied verbatim into
	// the event's sourceSemanticId (Part 1: "semanticId of the source event
	// element, if available"). The change type travels in its own field; the
	// router reads the semanticId only to restrict a BEE whose semanticId is a
	// recognised change-type IRI to that kind (route.changeTypeVocabulary).
	SemanticID map[string]any

	// EventElementIDShortPath is the idShort path of the BasicEventElement
	// itself within its Submodel (AASd-128 bracket notation for
	// SubmodelElementList children, e.g. "SMC_1.Events[0]"). It identifies the
	// subscription and feeds the outgoing event's `source` reference. Empty
	// when the backend cannot reconstruct it — `source` is then omitted on
	// the wire.
	EventElementIDShortPath string

	// Direction is the BasicEventElement's "direction" as its Part 1 literal,
	// "input" or "output". Empty when absent or not a defined literal.
	Direction string

	// State is the BasicEventElement's "state" as its Part 1 literal, "on" or
	// "off". Empty when absent or not a defined literal.
	State string

	// EventElementKeys address the BasicEventElement within its Submodel, one
	// key per level from the top-level element down to the BEE, each with its
	// concrete key type; a key following a SubmodelElementList key carries the
	// item's position (AASd-128). Together with a leading Submodel key they
	// form the event's `source` reference. Nil when the backend could not
	// reconstruct them.
	EventElementKeys []aasref.Key
}

// ResumeToken is an opaque, backend-specific marker representing a position
// in the database's change stream (e.g. a MongoDB resume token, a PostgreSQL
// LSN). Backends define their own concrete types; the caller treats the token
// as opaque — it only stores, passes, or compares it for equality.
//
// A scanner whose token is meant to seed a mirror.SourceAdapter.Start (the
// scan-then-stream startup of the index maintainer) must return a []byte
// in the checkpoint wire format of the matching adapter — the MongoDB scanner
// returns the raw resume-token document the submodel adapter accepts as
// ResumeAfter. The PostgreSQL scanner still returns a pglogrepl.LSN; it is
// converted when its streaming tier lands.
type ResumeToken any

// Active reports whether the BasicEventElement emits outgoing events. A BEE
// with direction "input" describes events flowing into the AAS, and one with
// state "off" has publishing switched off (IDTA AAS Events Discussion Paper,
// 05/2025). A missing or undefined value counts as active, so a model that
// omits either attribute keeps emitting.
func (d DiscoveredEventElement) Active() bool {
	return d.Direction != DirectionInput && d.State != StateOff
}

// Part 1 literals of Direction and StateOfEvent.
const (
	DirectionInput  = "input"
	DirectionOutput = "output"
	StateOn         = "on"
	StateOff        = "off"
)

// DirectionLiteral returns s if it is a Direction literal, else "".
func DirectionLiteral(s string) string {
	if s == DirectionInput || s == DirectionOutput {
		return s
	}
	return ""
}

// StateLiteral returns s if it is a StateOfEvent literal, else "".
func StateLiteral(s string) string {
	if s == StateOn || s == StateOff {
		return s
	}
	return ""
}
