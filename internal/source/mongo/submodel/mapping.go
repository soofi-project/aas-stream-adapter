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
// Mapping (see tasks #57, #86):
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
// trailing SmUpdated when non-element parts changed (#86). Without a
// pre-image, when the diff fails, or when it detects no change, the mapping
// falls back to a single whole-entity SmUpdated so no change is ever
// swallowed. The fallback is logged via log (nil-safe). wholeEntity skips the
// differential expansion entirely (see Config.WholeEntityEvents).
func mapChangeEvents(raw bson.Raw, log *slog.Logger, wholeEntity bool) ([]event.Event, error) {
	ce, err := cdc.DecodeChangeEvent(raw)
	if err != nil {
		return nil, err
	}

	ts := ce.Timestamp()

	switch ce.OperationType {
	case "insert":
		sm, err := decodeSubmodel(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for insert: %w", err)
		}
		return []event.Event{&event.SubmodelEvent{
			Type:      event.SmCreated,
			Submodel:  sm,
			Timestamp: ts,
		}}, nil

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
		}}, nil

	case "update", "replace":
		sm, err := decodeSubmodel(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for %s: %w", ce.OperationType, err)
		}
		if !wholeEntity {
			if events := tryDiff(ce, sm, ts, log); events != nil {
				return events, nil
			}
		}
		return []event.Event{&event.SubmodelEvent{
			Type:      event.SmUpdated,
			Submodel:  sm,
			Timestamp: ts,
		}}, nil

	default:
		// drop, dropDatabase, invalidate, rename → not Submodel lifecycle events.
		return nil, nil
	}
}

// tryDiff attempts pre-image-based differential expansion (#86) of an
// update/replace change. It returns nil when expansion is not possible — no
// pre-image on the event, pre-image undecodable, an element without idShort,
// or a no-op write — in which case the caller emits a whole-entity SmUpdated.
func tryDiff(ce cdc.ChangeEvent, post aastypes.ISubmodel, ts time.Time, log *slog.Logger) []event.Event {
	if len(ce.FullDocumentBeforeChange) == 0 {
		return nil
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
		return nil
	}
	events, err := diffEvents(pre, post, ts)
	if err != nil {
		log.Debug("mongo/submodel: differential expansion not possible, falling back to SM_UPDATED",
			"submodel_id", post.ID(), "error", err)
		return nil
	}
	if len(events) == 0 {
		// No detectable difference (no-op write): fall back rather than
		// swallowing the event.
		return nil
	}
	return events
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
