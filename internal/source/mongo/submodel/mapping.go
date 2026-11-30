package submodel

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/cdc"
)

// mapChangeEvents converts a raw MongoDB change-stream event (the document
// returned by ChangeStream.Decode) into one or more event.Events, or returns
// nil for operations that do not map to a Submodel lifecycle event (drop,
// invalidate, dropDatabase, rename).
//
// Mapping:
//
//   - insert  → SmCreated
//   - delete  → SmDeleted
//   - update  → differential SME events (with pre-image), else SmUpdated
//   - replace → differential SME events (with pre-image), else SmUpdated
//   - other   → nil
//
// For update/replace with a pre-image available (change stream opened with
// fullDocumentBeforeChange, pre-images enabled on the collection — see
// cdc.EnablePreImages), the pre and post submodels are diffed into
// element-granular SmeCreated / SmeUpdated / SmeDeleted events plus a
// trailing SmUpdated when non-element parts changed. A true no-op
// (successful diff with zero changes) intentionally emits no event — see
// tryDiff. Without a pre-image or when the diff itself fails, the mapping
// falls back to a single whole-entity SmUpdated so a real change is never
// swallowed just because we could not inspect it. The fallback is logged via
// log (nil-safe). opts selects whole-entity events or the post-image on
// element events (mapOptions).
func mapChangeEvents(raw bson.Raw, log *slog.Logger, opts mapOptions) ([]event.Event, error) {
	ce, err := cdc.DecodeChangeEvent(raw)
	if err != nil {
		return nil, err
	}
	events, _, err := mapDecodedChangeEvents(ce, log, opts)
	return events, err
}

// mapOptions selects how a change is mapped to events.
type mapOptions struct {
	// wholeEntity skips the differential expansion entirely (see
	// Config.WholeEntityEvents).
	wholeEntity bool
	// attachPostImage sets the submodel's post-image on every element event
	// of the differential expansion (see Config.AttachPostImage).
	attachPostImage bool
}

// mapDecodedChangeEvents is mapChangeEvents on an already decoded change. The
// pump decodes once and calls this, so the change is not decoded twice when it
// also needs the commit time and cluster time for a timing span — measurement
// that decodes a second time would report its own cost as pipeline time.
//
// changesRegistrations reports whether a differential expansion adds, removes
// or changes a BasicEventElement (registrationsChanged), for
// mirror.StreamItem.ChangesRegistrations. It is false for every other
// mapping: whole-submodel events are held by the route barrier anyway.
func mapDecodedChangeEvents(ce cdc.ChangeEvent, log *slog.Logger, opts mapOptions) (events []event.Event, changesRegistrations bool, err error) {
	ts := ce.Timestamp()

	switch ce.OperationType {
	case "insert":
		sm, err := decodeSubmodel(ce.FullDocument)
		if err != nil {
			return nil, false, fmt.Errorf("decode fullDocument for insert: %w", err)
		}
		return []event.Event{&event.SubmodelEvent{
			Type:      event.SmCreated,
			Submodel:  sm,
			Timestamp: ts,
		}}, false, nil

	case "delete":
		// Deletes carry no fullDocument, but with pre-images enabled the
		// removed document arrives as fullDocumentBeforeChange — use it so
		// SM_DELETED carries the full entity. Without it (or when it does not
		// decode) we synthesise a minimal Submodel carrying only the id so
		// downstream consumers can still identify which submodel was removed.
		sm := aastypes.ISubmodel(nil)
		if len(ce.FullDocumentBeforeChange) > 0 {
			if pre, err := decodeSubmodel(ce.FullDocumentBeforeChange); err == nil {
				sm = pre
			}
		}
		if sm == nil {
			sm = aastypes.NewSubmodel(ce.DocumentKey.ID)
		}
		return []event.Event{&event.SubmodelEvent{
			Type:      event.SmDeleted,
			Submodel:  sm,
			Timestamp: ts,
		}}, false, nil

	case "update", "replace":
		sm, err := decodeSubmodel(ce.FullDocument)
		if err != nil {
			return nil, false, fmt.Errorf("decode fullDocument for %s: %w", ce.OperationType, err)
		}
		if !opts.wholeEntity {
			if events, changed := tryDiff(ce, sm, ts, log, opts.attachPostImage); events != nil {
				// A non-nil slice — including an empty one — is the
				// authoritative diff result. An empty slice means a true
				// no-op (pre == post at the SDK-visible level): emit nothing
				// rather than a false-positive SmUpdated.
				return events, changed, nil
			}
		}
		return []event.Event{&event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  sm,
			Timestamp: ts,
		}}, false, nil

	default:
		// drop, dropDatabase, invalidate, rename → not Submodel lifecycle events.
		return nil, false, nil
	}
}

// tryDiff attempts pre-image-based differential expansion of an
// update/replace change. It returns nil when expansion is not possible — no
// pre-image on the event, pre-image undecodable, or diffEvents erroring — in
// which case the caller emits a whole-entity SmUpdated fallback so a real
// change is not swallowed just because we could not inspect it.
//
// It returns a non-nil slice (possibly empty) when expansion succeeded: the
// empty-slice case is a true no-op (pre and post are identical at the
// SDK-visible level — no element-level change and no non-element change),
// intentionally emitting no event rather than a false-positive SmUpdated.
// The trailing SmUpdated that diffEvents appends for a non-element
// change (idShort/description/administration) is still emitted.
//
// changesRegistrations reports whether the expansion adds, removes or changes
// a BasicEventElement (registrationsChanged); false whenever events is nil.
func tryDiff(ce cdc.ChangeEvent, post aastypes.ISubmodel, ts time.Time, log *slog.Logger, attachPostImage bool) (events []event.Event, changesRegistrations bool) {
	if len(ce.FullDocumentBeforeChange) == 0 {
		return nil, false
	}
	if log == nil {
		log = slog.Default()
	}
	pre, err := decodeSubmodel(ce.FullDocumentBeforeChange)
	if err != nil {
		// Warn (not debug): a persistently undecodable pre-image silently
		// disables all differential events and should be discoverable.
		log.Warn("mongo/submodel: pre-image undecodable, falling back to SM_UPDATED",
			"submodel_id", post.ID(), "error", err)
		return nil, false
	}
	events, err = diffEvents(pre, post, ts, attachPostImage)
	if err != nil {
		log.Debug("mongo/submodel: differential expansion not possible, falling back to SM_UPDATED",
			"submodel_id", post.ID(), "error", err)
		return nil, false
	}
	// Non-nil slice signals "diff succeeded". When len == 0 the pre and post
	// documents are byte-identical at the SDK-visible level (no element diff
	// AND no non-element diff): a true no-op. Returning an empty slice here
	// (rather than nil) tells the caller to emit nothing — see the comment
	// on mapChangeEvents for why this is the paper-correct behaviour.
	if events == nil {
		return []event.Event{}, false
	}
	return events, registrationsChanged(pre, post, events)
}

// decodeSubmodel converts the fullDocument of a change event (BSON) into an
// ISubmodel via the AAS Go SDK jsonization helper.
//
// The BSON-to-JSON-shaped-map decoding is delegated to cdc.DecodeDocument; the
// resulting map is then handed to the SDK's jsonization helper.
func decodeSubmodel(doc bson.Raw) (aastypes.ISubmodel, error) {
	m, err := cdc.DecodeDocument(doc)
	if err != nil {
		return nil, err
	}
	cdc.EnsureModelType(m, "Submodel")
	return jsonization.SubmodelFromJsonable(m)
}
