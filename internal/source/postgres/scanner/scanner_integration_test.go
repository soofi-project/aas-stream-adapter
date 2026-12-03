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
	"github.com/soofi-project/aas-stream-adapter/internal/scanner"
)

// The scanner builds the bridge's route index once, at startup. A read it
// cannot complete must fail the scan: a partial index lets the bridge report
// ready and silently drop every event of the BEEs it skipped (#279). These
// tests break one read at a time in BaSyx' own schema (itest.StartBasyxGoSchema)
// and expect Scan to fail at that read. Guards pin what must stay a non-error,
// so that a BEE deleted between the main query and its follow-up queries
// converges through the stream instead of stopping the bridge.
//
// The cases share one database and run in order. Each gets a fresh scanner,
// so no statement cached by an earlier case can fail before the read under
// test (pgx caches prepared statements per connection, and a cached plan
// whose result type changed fails with "cached plan must not change result
// type"). Schema changes are reverted in t.Cleanup; the table drop comes last.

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

// seedSemanticID gives the BEE a semanticId of refType with one key of
// keyType, in the relational tables, plus payload as its JSON copy unless
// payload is "".
func seedSemanticID(ctx context.Context, t *testing.T, pool *pgxpool.Pool, refType, keyType int, payload string) {
	t.Helper()
	exec(ctx, t, pool, `INSERT INTO submodel_element_semantic_id_reference (id, type) VALUES ($1, $2)`, scanBEEID, refType)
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

// alterColumnToText retypes table.column to text, sets the row with id to a
// non-numeric value, and restores the integer column and value at cleanup.
// A non-numeric value, so pgx cannot parse it into an int either.
func alterColumnToText(ctx context.Context, t *testing.T, pool *pgxpool.Pool, table, column string, id, restore int) {
	t.Helper()
	exec(ctx, t, pool, fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN %s TYPE text`, table, column))
	t.Cleanup(func() {
		exec(ctx, t, pool, fmt.Sprintf(`UPDATE %s SET %s = $2 WHERE id = $1`, table, column), id, fmt.Sprint(restore))
		exec(ctx, t, pool, fmt.Sprintf(`ALTER TABLE %[1]s ALTER COLUMN %[2]s TYPE int USING %[2]s::int`, table, column))
	})
	exec(ctx, t, pool, fmt.Sprintf(`UPDATE %s SET %s = 'x' WHERE id = $1`, table, column), id)
}

// newScanner returns a scanner with its own pool, closed at cleanup.
func newScanner(ctx context.Context, t *testing.T, uri string) *postgresScanner {
	t.Helper()
	s, err := New(ctx, Config{URI: uri})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// wantScanError runs Scan and expects it to fail at stage, the part of the
// error message that names the read: "scan row", "semanticId:" or
// "key chain:". The per-element stages must also name the BEE.
func wantScanError(ctx context.Context, t *testing.T, s *postgresScanner, stage string) {
	t.Helper()
	got, _, err := s.Scan(ctx)
	if err == nil {
		t.Fatalf("Scan returned %d elements and no error, want an error at %q", len(got), stage)
	}
	if !strings.Contains(err.Error(), stage) {
		t.Errorf("Scan error %q, want it at %q", err, stage)
	}
	if stage != "scan row" && !strings.Contains(err.Error(), `"Coll.BEE"`) {
		t.Errorf("Scan error %q does not name the BEE Coll.BEE", err)
	}
}

// wantOneBEE runs Scan, expects it to succeed with the fixture's BEE and
// returns it.
func wantOneBEE(ctx context.Context, t *testing.T, s *postgresScanner) scanner.DiscoveredEventElement {
	t.Helper()
	got, _, err := s.Scan(ctx)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(got) != 1 || got[0].EventElementIDShortPath != "Coll.BEE" {
		t.Fatalf("Scan = %+v, want one BEE at Coll.BEE", got)
	}
	// The route index barrier is seeded from this (#290): without it a
	// restart after a barrier failure would time out on the replay again.
	if s.LastScanCommitID() == "" {
		t.Error("LastScanCommitID after Scan is empty, want the captured LSN")
	}
	return got[0]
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

	extRef := int(aastypes.ReferenceTypesExternalReference)
	globalRef := int(aastypes.KeyTypesGlobalReference)

	// Guards: what must scan without an error.
	t.Run("no semanticId scans", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		got := wantOneBEE(ctx, t, newScanner(ctx, t, uri))
		if got.SemanticID != nil {
			t.Errorf("SemanticID = %v, want nil", got.SemanticID)
		}
		if len(got.EventElementKeys) != 2 || got.EventElementKeys[0].Type != "SubmodelElementCollection" || got.EventElementKeys[1].Type != "BasicEventElement" {
			t.Errorf("EventElementKeys = %+v, want typed chain Coll/BEE", got.EventElementKeys)
		}
	})
	t.Run("semanticId from key tables scans", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, extRef, globalRef, "")
		got := wantOneBEE(ctx, t, newScanner(ctx, t, uri))
		keys, _ := got.SemanticID["keys"].([]any)
		if got.SemanticID["type"] != "ExternalReference" || len(keys) != 1 {
			t.Errorf("SemanticID = %v, want an ExternalReference with one key", got.SemanticID)
		}
	})
	t.Run("semanticId payload wins", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, extRef, globalRef,
			`{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:sem:bee"}],"referredSemanticId":{"type":"ExternalReference","keys":[{"type":"GlobalReference","value":"urn:sem:referred"}]}}`)
		got := wantOneBEE(ctx, t, newScanner(ctx, t, uri))
		if got.SemanticID["referredSemanticId"] == nil {
			t.Errorf("SemanticID = %v, want the payload's referredSemanticId", got.SemanticID)
		}
	})
	// A chain that does not match the path, as after a concurrent delete or
	// move: warn and fall back, no error.
	t.Run("chain not matching the path scans untyped", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		exec(ctx, t, pool, `UPDATE submodel_element SET idshort_path = 'Coll.Mid.BEE' WHERE id = $1`, scanBEEID)
		got, _, err := newScanner(ctx, t, uri).Scan(ctx)
		if err != nil {
			t.Fatalf("Scan: %v", err)
		}
		if len(got) != 1 || got[0].EventElementKeys != nil {
			t.Errorf("Scan = %+v, want one BEE without typed keys", got)
		}
	})
	// An undefined model_type is the generic key type, not an error.
	t.Run("unknown model_type scans generic", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		exec(ctx, t, pool, `UPDATE submodel_element SET model_type = 999 WHERE id = $1`, scanCollID)
		got := wantOneBEE(ctx, t, newScanner(ctx, t, uri))
		if len(got.EventElementKeys) != 2 || got.EventElementKeys[0].Type != "SubmodelElement" {
			t.Errorf("EventElementKeys = %+v, want generic first key", got.EventElementKeys)
		}
	})

	// B4-F46: undefined enum values are errors, as in the stream's
	// reconstruction, not marker strings.
	t.Run("unknown key type", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, extRef, 999, "")
		wantScanError(ctx, t, newScanner(ctx, t, uri), "semanticId:")
	})
	t.Run("unknown reference type", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, 7, globalRef, "")
		wantScanError(ctx, t, newScanner(ctx, t, uri), "semanticId:")
	})
	// B4-F46: a payload that is valid JSON but no Reference object stops the
	// stream's reconstruction; the scan must not fall back to the key tables.
	t.Run("non-object semanticId payload", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, extRef, globalRef, `[]`)
		wantScanError(ctx, t, newScanner(ctx, t, uri), "semanticId:")
	})
	// B4-F46: a key row that cannot be scanned was skipped, leaving a shorter
	// key list.
	t.Run("semanticId key row scan error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		seedSemanticID(ctx, t, pool, extRef, globalRef, "")
		exec(ctx, t, pool, `ALTER TABLE submodel_element_semantic_id_reference_key ALTER COLUMN type TYPE text`)
		t.Cleanup(func() {
			exec(ctx, t, pool, `UPDATE submodel_element_semantic_id_reference_key SET type = $1`, fmt.Sprint(globalRef))
			exec(ctx, t, pool, `ALTER TABLE submodel_element_semantic_id_reference_key ALTER COLUMN type TYPE int USING type::int`)
		})
		exec(ctx, t, pool, `UPDATE submodel_element_semantic_id_reference_key SET type = 'x'`)
		wantScanError(ctx, t, newScanner(ctx, t, uri), "semanticId:")
	})
	// B4-F48: the key chain query reads model_type, the main JOIN does not.
	t.Run("key chain scan error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		alterColumnToText(ctx, t, pool, "submodel_element", "model_type", scanCollID, int(aastypes.ModelTypeSubmodelElementCollection))
		wantScanError(ctx, t, newScanner(ctx, t, uri), "key chain: scan model_type")
	})
	// B4-F43, a guard: a row of the main query that cannot be scanned. pgx
	// makes a scan error fatal for the result set and rows.Err returns it, so
	// this failed the scan before #279 too; it pins that behaviour.
	t.Run("row scan error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		alterColumnToText(ctx, t, pool, "basic_event_element", "direction", scanBEEID, int(aastypes.DirectionOutput))
		wantScanError(ctx, t, newScanner(ctx, t, uri), "scan row")
	})
	// B4-F46: any read error of the semanticId, here a missing table the main
	// JOIN does not touch. Last, since the table stays dropped.
	t.Run("semanticId read error", func(t *testing.T) {
		seedScanFixture(ctx, t, pool)
		exec(ctx, t, pool, `DROP TABLE submodel_element_semantic_id_reference_payload CASCADE`)
		wantScanError(ctx, t, newScanner(ctx, t, uri), "semanticId: query semanticId")
	})
}
