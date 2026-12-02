//go:build integration

package scanner

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// The scanner builds the bridge's route index once, at startup. A read it
// cannot complete must fail the scan: a partial index lets the bridge report
// ready and silently drop every event of the BEEs it skipped (#279). These
// tests break one read at a time in BaSyx' own schema (itest.StartBasyxGoSchema)
// and expect Scan to return an error. The cases share one database and run in
// order; the schema-changing ones come last and the table drop last of all.

const (
	scanSMID   = 1
	scanCollID = 10
	scanBEEID  = 11
)

// seedScanFixture writes one submodel with a top-level collection that holds
// one BasicEventElement, after clearing what a previous case left behind.
func seedScanFixture(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	exec(ctx, t, pool, `TRUNCATE submodel CASCADE`)
	exec(ctx, t, pool, `INSERT INTO submodel (id, submodel_identifier, id_short, kind) VALUES ($1, 'urn:sm:scan', 'Scan', 0)`, scanSMID)
	exec(ctx, t, pool, `INSERT INTO submodel_element (id, submodel_id, root_sme_id, parent_sme_id, position, id_short, model_type, idshort_path)
		VALUES ($1, $2, $1, NULL, 0, 'Coll', $3, 'Coll')`,
		scanCollID, scanSMID, int(aastypes.ModelTypeSubmodelElementCollection))
	exec(ctx, t, pool, `INSERT INTO submodel_element (id, submodel_id, root_sme_id, parent_sme_id, position, id_short, model_type, idshort_path)
		VALUES ($1, $2, $3, $3, 0, 'BEE', $4, 'Coll.BEE')`,
		scanBEEID, scanSMID, scanCollID, int(aastypes.ModelTypeBasicEventElement))
	exec(ctx, t, pool, `INSERT INTO basic_event_element (id, observed, direction, state, message_topic)
		VALUES ($1, '{"type":"ModelReference","keys":[{"type":"Submodel","value":"urn:sm:scan"}]}', $2, $3, 't')`,
		scanBEEID, int(aastypes.DirectionOutput), int(aastypes.StateOfEventOn))
}

// seedSemanticID gives the BEE a semanticId with one key of keyType, in the
// relational tables, plus payload as its JSON copy unless payload is "".
func seedSemanticID(ctx context.Context, t *testing.T, pool *pgxpool.Pool, keyType int, payload string) {
	t.Helper()
	exec(ctx, t, pool, `INSERT INTO submodel_element_semantic_id_reference (id, type) VALUES ($1, $2)`,
		scanBEEID, int(aastypes.ReferenceTypesExternalReference))
	exec(ctx, t, pool, `INSERT INTO submodel_element_semantic_id_reference_key (reference_id, position, type, value) VALUES ($1, 0, $2, 'urn:sem:bee')`,
		scanBEEID, keyType)
	if payload != "" {
		exec(ctx, t, pool, `INSERT INTO submodel_element_semantic_id_reference_payload (reference_id, parent_reference_payload) VALUES ($1, $2::jsonb)`,
			scanBEEID, payload)
	}
}

func exec(ctx context.Context, t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec: %v\nstatement: %s", err, sql)
	}
}

// wantScanError runs Scan and expects it to fail, naming the BEE.
func wantScanError(ctx context.Context, t *testing.T, s *postgresScanner) {
	t.Helper()
	got, _, err := s.Scan(ctx)
	if err == nil {
		t.Fatalf("Scan returned %d elements and no error, want an error", len(got))
	}
	if !strings.Contains(err.Error(), "Coll.BEE") && !strings.Contains(err.Error(), fmt.Sprint(scanBEEID)) {
		t.Errorf("Scan error %q does not name the BEE (Coll.BEE or sme_id %d)", err, scanBEEID)
	}
}

func TestScanFailsOnReadErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	uri := itest.StartBasyxGoSchema(ctx, t)
	pool, err := pgxpool.New(ctx, uri)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	s, err := New(ctx, Config{URI: uri})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close()

	// Guard, green before and after the fix: a BEE without a semanticId and
	// one with a well-formed semanticId both scan.
	t.Run("no semanticId scans", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		got, _, err := s.Scan(ctx)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(got) != 1 || got[0].SemanticID != nil || got[0].EventElementIDShortPath != "Coll.BEE" {
			t.Fatalf("Scan = %+v, want one BEE at Coll.BEE without semanticId", got)
		}
		if len(got[0].EventElementKeys) != 2 || got[0].EventElementKeys[0].Type != "SubmodelElementCollection" {
			t.Errorf("EventElementKeys = %+v, want typed chain Coll/BEE", got[0].EventElementKeys)
		}
	})
	t.Run("well-formed semanticId scans", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, int(aastypes.KeyTypesGlobalReference), "")
		got, _, err := s.Scan(ctx)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(got) != 1 || got[0].SemanticID == nil {
			t.Fatalf("Scan = %+v, want one BEE with semanticId", got)
		}
	})

	// B4-F46: an undefined key type is an error, as in the stream's
	// reconstruction, not a marker string.
	t.Run("unknown key type", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, 999, "")
		wantScanError(ctx, t, s)
	})

	// B4-F46: a payload that is valid JSON but no Reference object stops the
	// stream's reconstruction; the scan must not fall back to the key tables.
	t.Run("non-object semanticId payload", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, int(aastypes.KeyTypesGlobalReference), `[]`)
		wantScanError(ctx, t, s)
	})

	// B4-F48: the key chain query reads model_type, the main JOIN does not.
	// A model_type that cannot be read fails only the chain.
	t.Run("key chain read error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		exec(ctx, t, pool, `ALTER TABLE submodel_element ALTER COLUMN model_type TYPE text`)
		exec(ctx, t, pool, `UPDATE submodel_element SET model_type = 'x' WHERE id = $1`, scanCollID)
		wantScanError(ctx, t, s)
		exec(ctx, t, pool, `UPDATE submodel_element SET model_type = $2 WHERE id = $1`, scanCollID, fmt.Sprint(int(aastypes.ModelTypeSubmodelElementCollection)))
		exec(ctx, t, pool, `ALTER TABLE submodel_element ALTER COLUMN model_type TYPE int USING model_type::int`)
	})

	// B4-F43, a guard: a row of the main query that cannot be scanned. pgx
	// makes a scan error fatal for the result set and rows.Err returns it, so
	// this failed the scan before #279 too; it pins that behaviour. A
	// non-numeric value, so pgx cannot parse it into *int either.
	t.Run("row scan error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		exec(ctx, t, pool, `ALTER TABLE basic_event_element ALTER COLUMN direction TYPE text`)
		exec(ctx, t, pool, `UPDATE basic_event_element SET direction = 'x' WHERE id = $1`, scanBEEID)
		got, _, err := s.Scan(ctx)
		if err == nil {
			t.Fatalf("Scan returned %d elements and no error, want an error", len(got))
		}
		exec(ctx, t, pool, `UPDATE basic_event_element SET direction = $2 WHERE id = $1`, scanBEEID, fmt.Sprint(int(aastypes.DirectionOutput)))
		exec(ctx, t, pool, `ALTER TABLE basic_event_element ALTER COLUMN direction TYPE int USING direction::int`)
	})

	// B4-F46: any read error of the semanticId, here a missing table the main
	// JOIN does not touch. Last, since the table stays dropped.
	t.Run("semanticId read error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		exec(ctx, t, pool, `DROP TABLE submodel_element_semantic_id_reference_payload CASCADE`)
		wantScanError(ctx, t, s)
	})
}
