package conceptdescription

import (
	"context"
	"log/slog"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/cdc"
	"github.com/soofi-project/aas-stream-adapter/internal/source/postgres/pgq"
)

func cdRow(ct cdc.ChangeType, id string) cdc.Change {
	return cdc.Change{Type: ct, Table: "concept_description", Columns: map[string][]byte{"id": []byte(id)}}
}

func TestDeriveClassification(t *testing.T) {
	cases := []struct {
		name    string
		changes []cdc.Change
		want    []event.ConceptDescriptionEventType
	}{
		{"PUT is one updated", []cdc.Change{cdRow(cdc.Delete, "urn:cd"), cdRow(cdc.Insert, "urn:cd")}, []event.ConceptDescriptionEventType{event.CdUpdated}},
		{"create", []cdc.Change{cdRow(cdc.Insert, "urn:cd")}, []event.ConceptDescriptionEventType{event.CdCreated}},
		{"delete reads nothing", []cdc.Change{cdRow(cdc.Delete, "urn:cd")}, []event.ConceptDescriptionEventType{event.CdDeleted}},
		{"insert then delete is nothing", []cdc.Change{cdRow(cdc.Insert, "urn:cd"), cdRow(cdc.Delete, "urn:cd")}, nil},
		{"two in one commit", []cdc.Change{cdRow(cdc.Insert, "urn:a"), cdRow(cdc.Update, "urn:b")}, []event.ConceptDescriptionEventType{event.CdCreated, event.CdUpdated}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := NewDeriver(slog.Default())
			d.read = func(_ context.Context, _ pgq.Querier, id string) (aastypes.IConceptDescription, error) {
				if c.name == "delete reads nothing" {
					t.Fatal("a delete must not read")
				}
				return aastypes.NewConceptDescription(id), nil
			}
			tg := cdc.TxGroup{Changes: c.changes, Tables: map[string]bool{"concept_description": true}, CommitTime: time.Unix(1, 0)}
			dv, err := d.Resolve(context.Background(), nil, tg)
			if err != nil {
				t.Fatal(err)
			}
			evs, err := dv.Derive(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(evs) != len(c.want) {
				t.Fatalf("events %+v, want %v", evs, c.want)
			}
			for i, w := range c.want {
				if got := evs[i].(*event.ConceptDescriptionEvent).Type; got != w {
					t.Errorf("event %d: %v, want %v", i, got, w)
				}
			}
		})
	}
}
