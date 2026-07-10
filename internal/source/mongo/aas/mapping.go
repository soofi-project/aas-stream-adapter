package aas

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
// nil for operations that do not map to an AAS lifecycle event (drop,
// invalidate, dropDatabase, rename).
//
// Mapping (see tasks #11, #86):
//
//   - insert  → AasCreated
//   - delete  → AasDeleted
//   - update  → differential events (with pre-image), else AasUpdated
//   - replace → differential events (with pre-image), else AasUpdated
//   - other   → nil
//
// For update/replace with a pre-image available (change stream opened with
// fullDocumentBeforeChange, pre-images enabled on the collection — see
// cdc.EnablePreImages), the pre and post shells are diffed into SmRefAdded /
// SmRefDeleted / AssetInformationSet events plus a trailing AasUpdated when
// other parts changed (#86). Without a pre-image, when the diff fails, or
// when it detects no change, the mapping falls back to a single whole-entity
// AasUpdated so no change is ever swallowed.
func mapChangeEvents(raw bson.Raw, log *slog.Logger) ([]event.Event, error) {
	ce, err := cdc.DecodeChangeEvent(raw)
	if err != nil {
		return nil, err
	}

	ts := ce.Timestamp()

	switch ce.OperationType {
	case "insert":
		aas, err := decodeAAS(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for insert: %w", err)
		}
		return []event.Event{&event.AasEvent{
			Type:      event.AasCreated,
			AAS:       aas,
			Timestamp: ts,
		}}, nil

	case "delete":
		// Deletes carry no fullDocument, but with pre-images enabled the
		// removed document arrives as fullDocumentBeforeChange — use it so
		// AAS_DELETED carries the full entity. Without it (or when it does
		// not decode) we synthesise a minimal AAS carrying only the id so
		// downstream consumers can still identify which shell was removed.
		shell := aastypes.IAssetAdministrationShell(nil)
		if len(ce.FullDocumentBeforeChange) > 0 {
			if pre, err := decodeAAS(ce.FullDocumentBeforeChange); err == nil {
				shell = pre
			}
		}
		if shell == nil {
			shell = aastypes.NewAssetAdministrationShell(ce.DocumentKey.ID, nil)
		}
		return []event.Event{&event.AasEvent{
			Type:      event.AasDeleted,
			AAS:       shell,
			Timestamp: ts,
		}}, nil

	case "update", "replace":
		aas, err := decodeAAS(ce.FullDocument)
		if err != nil {
			return nil, fmt.Errorf("decode fullDocument for %s: %w", ce.OperationType, err)
		}
		if events := tryDiff(ce, aas, ts, log); events != nil {
			return events, nil
		}
		return []event.Event{&event.AasEvent{
			Type:      event.AasUpdated,
			AAS:       aas,
			Timestamp: ts,
		}}, nil

	default:
		// drop, dropDatabase, invalidate, rename → not AAS lifecycle events.
		return nil, nil
	}
}

// tryDiff attempts pre-image-based differential expansion (#86) of an
// update/replace change. It returns nil when expansion is not possible — no
// pre-image on the event, pre-image undecodable, or a no-op write — in which
// case the caller emits a whole-entity AasUpdated.
func tryDiff(ce cdc.ChangeEvent, post aastypes.IAssetAdministrationShell, ts time.Time, log *slog.Logger) []event.Event {
	if len(ce.FullDocumentBeforeChange) == 0 {
		return nil
	}
	if log == nil {
		log = slog.Default()
	}
	pre, err := decodeAAS(ce.FullDocumentBeforeChange)
	if err != nil {
		// Warn (not debug): a persistently undecodable pre-image silently
		// disables all differential events and should be discoverable.
		log.Warn("mongo/aas: pre-image undecodable, falling back to AAS_UPDATED",
			"aas_id", post.ID(), "error", err)
		return nil
	}
	events, err := diffEvents(pre, post, ts)
	if err != nil {
		log.Debug("mongo/aas: differential expansion not possible, falling back to AAS_UPDATED",
			"aas_id", post.ID(), "error", err)
		return nil
	}
	if len(events) == 0 {
		// No detectable difference (no-op write): fall back rather than
		// swallowing the event.
		return nil
	}
	return events
}

// decodeAAS converts the fullDocument of a change event (BSON) into an
// IAssetAdministrationShell via the AAS Go SDK jsonization helper.
//
// The BSON-to-JSON-shaped-map decoding is delegated to cdc.DecodeDocument; the
// resulting map is then handed to the SDK's jsonization helper.
func decodeAAS(doc bson.Raw) (aastypes.IAssetAdministrationShell, error) {
	m, err := cdc.DecodeDocument(doc)
	if err != nil {
		return nil, err
	}
	cdc.EnsureModelType(m, "AssetAdministrationShell")
	return jsonization.AssetAdministrationShellFromJsonable(m)
}
