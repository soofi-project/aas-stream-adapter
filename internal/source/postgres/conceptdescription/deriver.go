// Package conceptdescription derives ConceptDescription events inside the
// replica engine. BaSyx Go keeps a concept description as one JSONB row keyed
// by its identifier, so identity needs nothing from before the commit: the
// row's own key is the identifier, in every tuple including a delete's.
package conceptdescription

import (
	"context"
	"fmt"
	"log/slog"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/replica"
)

// SourceName labels this stream's spans and logs.
const SourceName = "postgresql-concept-description-repo"

// Deriver derives the concept-description stream's events.
type Deriver struct {
	log *slog.Logger
	// read is a test seam; production reads the post-commit replica.
	read func(ctx context.Context, q pgq.Querier, id string) (aastypes.IConceptDescription, error)
}

// NewDeriver returns a Deriver.
func NewDeriver(log *slog.Logger) *Deriver {
	if log == nil {
		log = slog.Default()
	}
	return &Deriver{log: log, read: readFullConceptDescription}
}

var _ replica.Deriver = (*Deriver)(nil)

// Resolve implements replica.Deriver. A PUT is a delete plus an insert of the
// same identifier; classification collapses it to one update.
func (d *Deriver) Resolve(_ context.Context, _ pgq.Querier, tg cdc.TxGroup) (replica.Derivation, error) {
	if !tg.Tables["concept_description"] {
		return nil, nil
	}
	roots := cdc.ClassifyRootChanges(tg.Changes, "concept_description",
		func(c cdc.Change) string { return string(c.Columns["id"]) })
	return &derivation{d: d, roots: roots, tg: tg}, nil
}

type derivation struct {
	d     *Deriver
	roots []cdc.RootChange
	tg    cdc.TxGroup
}

func (x *derivation) Derive(ctx context.Context, q pgq.Querier) ([]event.Event, error) {
	ts := x.tg.CommitTime
	var events []event.Event
	for _, r := range x.roots {
		switch r.Outcome {
		case cdc.RootDeleted:
			events = append(events, &event.ConceptDescriptionEvent{
				Type: event.CdDeleted, ConceptDescription: aastypes.NewConceptDescription(r.ID), Timestamp: ts,
			})
		case cdc.RootCreated, cdc.RootUpdated:
			typ := event.CdCreated
			if r.Outcome == cdc.RootUpdated {
				typ = event.CdUpdated
			}
			cd, err := x.d.read(ctx, q, r.ID)
			if err != nil {
				return nil, fmt.Errorf("read concept description %q after the commit: %w", r.ID, err)
			}
			events = append(events, &event.ConceptDescriptionEvent{Type: typ, ConceptDescription: cd, Timestamp: ts})
		}
	}
	return events, nil
}
