//go:build integration

package pgsource

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/FriedJannik/aas-go-sdk/jsonization"
	"github.com/jackc/pgx/v5"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// shell compares an AAS event's shell with GET /shells/{id}.
func (c *comparer) shell(step string, ev *event.AasEvent) {
	c.t.Helper()
	got, err := jsonization.ToJsonable(ev.AAS)
	if err != nil {
		c.diffs = append(c.diffs, fmt.Sprintf("%s: event shell does not serialize: %v", step, err))
		return
	}
	want := c.rest(c.api.GetShell(ev.AAS.ID()))
	diffJSON(step+" "+ev.AAS.ID(), jsonRoundTrip(c.t, got), want, nil, "", &c.diffs)
}

// TestShellMatchesREST drives every REST write on a shell that BaSyx Go 1.1.5
// stores in a table of its own, and compares each event with GET
// /shells/{id}. Each of these writes can leave the aas row alone (BaSyx
// reconciles in place), so each must yield its own AAS_UPDATED. The fixture
// sets every attribute of a shell, its assetInformation and its
// specificAssetIds. Rows of the registry share specific_asset_id with the
// shells; writing them must yield no shell event and must not stop the
// engine.
//
//	go test -tags integration -timeout 30m -run TestShellMatchesREST ./internal/source/postgres/pgsource/ -v
func TestShellMatchesREST(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	st := itest.StartBasyxGoStack(ctx, t)

	p, err := Open(ctx, Config{
		PrimaryURI: st.Primary.QueryURI, ReplicaURI: st.ReplicaURI, Slot: shellParitySlot,
		Streams: gateStreams(gateLogger()), Logger: gateLogger(),
	})
	must(t, err)
	t.Cleanup(p.Close)

	primary, err := pgx.Connect(ctx, st.Primary.QueryURI)
	must(t, err)
	t.Cleanup(func() { primary.Close(context.Background()) })
	health := allKindsHealth{t: t, p: p, primary: primary, ctx: ctx}
	cmp := &comparer{t: t, api: st.API}
	defer cmp.report()
	rd := newEventReader(ctx, t, p, "aas")

	const quiet, max = 2 * time.Second, 30 * time.Second
	// step runs one write and expects exactly one shell event of typ.
	step := func(name string, typ event.AasEventType, write func() error) {
		t.Helper()
		before := health.walPosition()
		if err := write(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		evs := rd.untilQuiet(1, quiet, max)
		health.check(name, before)
		if len(evs) != 1 {
			t.Errorf("%s: got %v, want one %s", name, describeAll(t, evs), typ)
			return
		}
		ev, ok := evs[0].(*event.AasEvent)
		if !ok || ev.Type != typ {
			t.Errorf("%s: got %v, want one %s", name, describeAll(t, evs), typ)
			return
		}
		if typ != event.AasDeleted {
			cmp.shell(name, ev)
		}
	}
	putAssetInformation := func(mutate func(ids []any)) func() error {
		return func() error {
			ids := shellParityChangedSpecificAssetIDs()
			mutate(ids)
			return st.API.PutAssetInformation(shellParityID, shellParityAssetInformation(ids))
		}
	}
	first := func(ids []any) map[string]any { return ids[0].(map[string]any) }
	second := func(ids []any) map[string]any { return ids[1].(map[string]any) }

	step("create", event.AasCreated, func() error { return st.API.CreateShell(shellParityShell()) })
	// The upload writes only thumbnail_file_element (and the binary store);
	// REST then reports BaSyx' managed path.
	step("thumbnail upload", event.AasUpdated, func() error {
		return st.API.PutThumbnail(shellParityID, "thumb.png", "image/png", []byte("\x89PNG\r\n\x1a\nparity"))
	})
	// The delete keeps the row and sets its value to NULL.
	step("thumbnail delete", event.AasUpdated, func() error { return st.API.DeleteThumbnail(shellParityID) })
	// Each of the following asset-information PUTs writes only the tables of
	// the attribute it changes; the thumbnail stays as the fixture sets it.
	step("asset information: specificAssetIds", event.AasUpdated, putAssetInformation(func([]any) {}))
	step("asset information: semanticId only", event.AasUpdated, putAssetInformation(func(ids []any) {
		second(ids)["semanticId"] = spExternalRef("urn:test:partNumber:changed")
	}))
	step("asset information: externalSubjectId only", event.AasUpdated, putAssetInformation(func(ids []any) {
		second(ids)["semanticId"] = spExternalRef("urn:test:partNumber:changed")
		ext := first(ids)["externalSubjectId"].(map[string]any)
		ext["keys"] = []any{spKey("GlobalReference", "urn:test:subject:changed")}
		ext["referredSemanticId"] = spExternalRef("urn:test:subject:semantic:changed")
	}))
	step("asset information: supplementalSemanticIds only", event.AasUpdated, putAssetInformation(func(ids []any) {
		second(ids)["semanticId"] = spExternalRef("urn:test:partNumber:changed")
		ext := first(ids)["externalSubjectId"].(map[string]any)
		ext["keys"] = []any{spKey("GlobalReference", "urn:test:subject:changed")}
		ext["referredSemanticId"] = spExternalRef("urn:test:subject:semantic:changed")
		supp := second(ids)["supplementalSemanticIds"].([]any)
		supp[0].(map[string]any)["keys"] = []any{spKey("GlobalReference", "urn:test:supp:1:changed")}
	}))
	step("asset information: externalSubjectId removed", event.AasUpdated, putAssetInformation(func(ids []any) {
		second(ids)["semanticId"] = spExternalRef("urn:test:partNumber:changed")
		delete(first(ids), "externalSubjectId")
		supp := second(ids)["supplementalSemanticIds"].([]any)
		supp[0].(map[string]any)["keys"] = []any{spKey("GlobalReference", "urn:test:supp:1:changed")}
	}))
	step("submodel reference post", event.AasUpdated, func() error {
		return st.API.CreateSubmodelReference(shellParityID, spSubmodelRef(shellParitySM3, "urn:test:sm3:semantic"))
	})
	step("submodel reference delete", event.AasUpdated, func() error {
		return st.API.DeleteSubmodelReference(shellParityID, shellParitySM1)
	})
	// A shell PUT that changes only a reference's referredSemanticId writes
	// only aas_submodel_reference_payload.
	step("shell put: referredSemanticId only", event.AasUpdated, func() error {
		raw, err := st.API.GetShell(shellParityID)
		if err != nil {
			return err
		}
		s := strings.Replace(string(raw), "urn:test:sm3:semantic", "urn:test:sm3:semantic:changed", 1)
		return st.API.PutShell(shellParityID, []byte(s))
	})

	// Registry rows: a specificAssetId with its externalSubjectId and no
	// asset_information_id, inserted, changed and deleted on the primary.
	registry := func(name, sql string) {
		t.Helper()
		before := health.walPosition()
		if _, err := primary.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		evs := rd.untilQuiet(0, quiet, max)
		health.check(name, before)
		if len(evs) != 0 {
			t.Errorf("%s: got %v, want no shell event", name, describeAll(t, evs))
		}
	}
	registry("registry insert", `
		WITH s AS (INSERT INTO specific_asset_id (position, name, value) VALUES (0, 'registry', 'r1') RETURNING id),
		     r AS (INSERT INTO specific_asset_id_external_subject_id_reference (id, type) SELECT id, 1 FROM s RETURNING id),
		     k AS (INSERT INTO specific_asset_id_external_subject_id_reference_key (reference_id, position, type, value) SELECT id, 0, 11, 'urn:registry' FROM r)
		INSERT INTO specific_asset_id_external_subject_id_reference_payload (reference_id, parent_reference_payload) SELECT id, '{}' FROM r`)
	registry("registry update", `UPDATE specific_asset_id SET value = 'r2' WHERE name = 'registry'`)
	registry("registry key update", `
		UPDATE specific_asset_id_external_subject_id_reference_key SET value = 'urn:registry:2' WHERE value = 'urn:registry'`)
	registry("registry delete", `
		WITH s AS (SELECT id FROM specific_asset_id WHERE name = 'registry'),
		     p AS (DELETE FROM specific_asset_id_external_subject_id_reference_payload WHERE reference_id IN (SELECT id FROM s)),
		     k AS (DELETE FROM specific_asset_id_external_subject_id_reference_key WHERE reference_id IN (SELECT id FROM s)),
		     r AS (DELETE FROM specific_asset_id_external_subject_id_reference WHERE id IN (SELECT id FROM s))
		DELETE FROM specific_asset_id WHERE id IN (SELECT id FROM s)`)

	step("delete", event.AasDeleted, func() error { return st.API.DeleteShell(shellParityID) })
}
