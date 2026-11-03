//go:build integration

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	pgSubmodel "github.com/soofi-project/aas-stream-adapter/internal/source/postgres/submodel"
)

// setupBridgeSchema creates a minimal BaSyx-Go-shaped schema covering every
// table postgres/submodel's monitoredTables lists (Adapter.New's
// CreatePublication needs them all to exist — see
// internal/source/postgres/submodel/whole_entity_integration_test.go for the
// same requirement), then seeds one submodel with two top-level Properties
// (PropA, PropB) and two BasicEventElements addressed at the SAME
// messageTopic: EventA observes PropA, EventB observes the whole Submodel, so
// a change to PropA reaches both. Two distinct BEEs sharing a destination must
// not collapse into one routed event.
//
// PropB carries no observer of its own; it is here so the submodel-scoped
// EventB has a sibling it could over-match, and so the schema keeps more than
// one element row.
func setupBridgeSchema(ctx context.Context, t *testing.T, pool *pgxpool.Pool) {
	t.Helper()

	for _, stmt := range []string{
		`DROP TABLE IF EXISTS basic_event_element, submodel_element_list, submodel_element_payload,
			submodel_element_semantic_id_reference_key, submodel_element_semantic_id_reference,
			operation_element, entity_element, annotated_relationship_element, relationship_element,
			reference_element, file_element, range_element, multilanguage_property_value,
			submodel_semantic_id_reference, blob_element, property_element, submodel_element,
			submodel_payload, submodel CASCADE`,
		`CREATE TABLE submodel (
			id                   BIGSERIAL PRIMARY KEY,
			submodel_identifier  varchar(2048) UNIQUE NOT NULL,
			id_short             varchar(128),
			category             varchar(128),
			kind                 int
		)`,
		`CREATE TABLE submodel_payload (
			submodel_id                         BIGINT PRIMARY KEY REFERENCES submodel(id) ON DELETE CASCADE,
			description_payload                 JSONB,
			displayname_payload                 JSONB,
			administrative_information_payload  JSONB,
			embedded_data_specification_payload JSONB,
			extensions_payload                  JSONB,
			qualifiers_payload                  JSONB,
			supplemental_semantic_ids_payload   JSONB
		)`,
		`CREATE TABLE submodel_element (
			id            BIGSERIAL PRIMARY KEY,
			submodel_id   BIGINT NOT NULL REFERENCES submodel(id) ON DELETE CASCADE,
			root_sme_id   BIGINT REFERENCES submodel_element(id) ON DELETE CASCADE,
			parent_sme_id BIGINT REFERENCES submodel_element(id) ON DELETE CASCADE,
			position      INTEGER,
			id_short      varchar(128),
			category      varchar(128),
			model_type    int NOT NULL,
			idshort_path  TEXT NOT NULL,
			depth         BIGINT
		)`,
		`CREATE TABLE property_element (
			id             BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			value_type     int NOT NULL,
			value_text     TEXT,
			value_num      NUMERIC,
			value_bool     BOOLEAN,
			value_time     TIME,
			value_date     DATE,
			value_datetime TIMESTAMPTZ
		)`,
		`CREATE TABLE blob_element (
			id           BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			content_type TEXT,
			value        BYTEA
		)`,
		`CREATE TABLE submodel_semantic_id_reference (
			id   BIGINT PRIMARY KEY REFERENCES submodel(id) ON DELETE CASCADE,
			type int NOT NULL
		)`,
		`CREATE TABLE multilanguage_property_value (
			id                  BIGSERIAL PRIMARY KEY,
			submodel_element_id BIGINT NOT NULL REFERENCES submodel_element(id) ON DELETE CASCADE,
			language            TEXT NOT NULL,
			text                TEXT NOT NULL
		)`,
		`CREATE TABLE range_element (
			id            BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			value_type    int NOT NULL,
			min_text      TEXT,  max_text      TEXT,
			min_num       NUMERIC, max_num     NUMERIC,
			min_time      TIME,   max_time     TIME,
			min_date      DATE,   max_date     DATE,
			min_datetime  TIMESTAMPTZ, max_datetime TIMESTAMPTZ
		)`,
		`CREATE TABLE file_element (
			id           BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			content_type TEXT,
			file_name    TEXT,
			value        TEXT
		)`,
		`CREATE TABLE reference_element (
			id    BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			value JSONB
		)`,
		`CREATE TABLE relationship_element (
			id     BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			first  JSONB,
			second JSONB
		)`,
		`CREATE TABLE annotated_relationship_element (
			id     BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			first  JSONB,
			second JSONB
		)`,
		`CREATE TABLE entity_element (
			id                 BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			entity_type        int NOT NULL,
			global_asset_id    TEXT,
			specific_asset_ids JSONB DEFAULT '[]'
		)`,
		`CREATE TABLE operation_element (
			id                 BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			input_variables    JSONB DEFAULT '[]',
			output_variables   JSONB DEFAULT '[]',
			inoutput_variables JSONB DEFAULT '[]'
		)`,
		`CREATE TABLE basic_event_element (
			id             BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			observed       JSONB,
			direction      int NOT NULL,
			state          int NOT NULL,
			message_topic  TEXT,
			message_broker JSONB,
			last_update    TIMESTAMPTZ,
			min_interval   INTERVAL,
			max_interval   INTERVAL
		)`,
		`CREATE TABLE submodel_element_list (
			id                       BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			order_relevant           BOOLEAN,
			semantic_id_list_element JSONB,
			type_value_list_element  int NOT NULL,
			value_type_list_element  int
		)`,
		`CREATE TABLE submodel_element_payload (
			submodel_element_id BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			description_payload JSONB DEFAULT '[]',
			displayname_payload JSONB DEFAULT '[]',
			administrative_information_payload JSONB DEFAULT '[]',
			embedded_data_specification_payload JSONB DEFAULT '[]',
			supplemental_semantic_ids_payload JSONB DEFAULT '[]',
			extensions_payload JSONB DEFAULT '[]',
			qualifiers_payload JSONB
		)`,
		`CREATE TABLE submodel_element_semantic_id_reference (
			id   BIGINT PRIMARY KEY REFERENCES submodel_element(id) ON DELETE CASCADE,
			type int NOT NULL
		)`,
		`CREATE TABLE submodel_element_semantic_id_reference_key (
			id           BIGSERIAL PRIMARY KEY,
			reference_id BIGINT NOT NULL REFERENCES submodel_element_semantic_id_reference(id) ON DELETE CASCADE,
			position     INTEGER NOT NULL,
			type         int NOT NULL,
			value        TEXT NOT NULL,
			UNIQUE(reference_id, position)
		)`,

		// The bridge also builds an AAS and a ConceptDescription source, which
		// publish and verify their tables at startup. The tables stay empty and
		// carry the columns the sources read when they rebuild an entity; no AAS or
		// CD event is driven here.
		`DROP TABLE IF EXISTS aas_submodel_reference_key, aas_submodel_reference, asset_information,
			aas_payload, aas, concept_description CASCADE`,
		`CREATE TABLE aas (
			id         BIGSERIAL PRIMARY KEY,
			aas_id     varchar(2048) UNIQUE NOT NULL,
			id_short   varchar(128),
			category   varchar(128)
		)`,
		`CREATE TABLE aas_payload (
			aas_id                              BIGINT PRIMARY KEY REFERENCES aas(id) ON DELETE CASCADE,
			description_payload                 JSONB,
			displayname_payload                 JSONB,
			administrative_information_payload  JSONB,
			embedded_data_specification_payload JSONB,
			extensions_payload                  JSONB,
			derived_from_payload                JSONB
		)`,
		`CREATE TABLE asset_information (
			asset_information_id BIGINT PRIMARY KEY REFERENCES aas(id) ON DELETE CASCADE,
			asset_kind           int,
			global_asset_id      TEXT,
			asset_type           TEXT
		)`,
		`CREATE TABLE aas_submodel_reference (
			id       BIGSERIAL PRIMARY KEY,
			aas_id   BIGINT NOT NULL REFERENCES aas(id) ON DELETE CASCADE,
			position INTEGER,
			type     int
		)`,
		`CREATE TABLE aas_submodel_reference_key (
			id           BIGSERIAL PRIMARY KEY,
			reference_id BIGINT NOT NULL REFERENCES aas_submodel_reference(id) ON DELETE CASCADE,
			position     INTEGER NOT NULL,
			type         int NOT NULL,
			value        TEXT NOT NULL
		)`,
		`CREATE TABLE concept_description (
			id   varchar(2048) PRIMARY KEY,
			data JSONB
		)`,

		// Seed: one submodel, two top-level Properties (model_type 11), two
		// BasicEventElements (model_type 20) sharing message_topic
		// "bee.itest.shared" but observing different Properties.
		`INSERT INTO submodel (id, submodel_identifier, id_short, category, kind)
		 VALUES (1, 'urn:sm:bridge-itest', 'BridgeTest', NULL, 0)`,

		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (10, 1, 10, NULL, 0, 'PropA', NULL, 11, 'PropA')`,
		`INSERT INTO property_element (id, value_type, value_text) VALUES (10, 7, 'initial-a')`,

		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (11, 1, 11, NULL, 1, 'PropB', NULL, 11, 'PropB')`,
		`INSERT INTO property_element (id, value_type, value_text) VALUES (11, 7, 'initial-b')`,

		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (20, 1, 20, NULL, 2, 'EventA', NULL, 20, 'EventA')`,
		`INSERT INTO basic_event_element (id, observed, direction, state, message_topic)
		 VALUES (20,
			'{"type":"ModelReference","keys":[{"type":"Submodel","value":"urn:sm:bridge-itest"},{"type":"Property","value":"PropA"}]}',
			1, 0, 'bee.itest.shared')`,

		`INSERT INTO submodel_element
			(id, submodel_id, root_sme_id, parent_sme_id, position, id_short, category, model_type, idshort_path)
		 VALUES (21, 1, 21, NULL, 3, 'EventB', NULL, 20, 'EventB')`,
		// EventB observes the whole Submodel, NOT a sibling Property: only an
		// observer whose scope contains PropA shares an event with EventA, and
		// a shared event is the precondition for the collapse this test guards.
		`INSERT INTO basic_event_element (id, observed, direction, state, message_topic)
		 VALUES (21,
			'{"type":"ModelReference","keys":[{"type":"Submodel","value":"urn:sm:bridge-itest"}]}',
			1, 0, 'bee.itest.shared')`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("setup bridge schema: %v\nstatement: %s", err, stmt)
		}
	}
}

// awaitSlotExists polls pg_replication_slots until slotName appears, or fails
// the test after timeout. A logical replication slot preserves WAL from the
// instant it is created (CreateSlot, called synchronously inside
// pgSubmodel.New, well before wiring.NewSource returns and long before
// mirror.Run ever calls Start/Stream), so once the slot exists a subsequent
// SQL write is guaranteed to be captured even though nothing is actively
// consuming yet — this is what makes waiting for existence (not "active")
// sufficient and race-free.
func awaitSlotExists(ctx context.Context, t *testing.T, pool *pgxpool.Pool, slotName string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		var exists bool
		if err := pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
			slotName,
		).Scan(&exists); err == nil && exists {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("replication slot %q did not appear within %s", slotName, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// collectNATSMessages waits for at least want messages to be available on
// subject and returns their payloads. It re-resolves the stream and opens a
// fresh ordered consumer (from the beginning) on every retry — cheap, and
// necessary early on since the routed destination's JetStream stream is
// provisioned lazily on first publish (see provisioningPublisher), so the
// stream may not exist yet when this is first called.
func collectNATSMessages(t *testing.T, url, subject string, want int, timeout time.Duration) [][]byte {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		msgs, err := tryCollectNATSMessages(url, subject, want, 2*time.Second)
		if err == nil && len(msgs) >= want {
			return msgs
		}
		lastErr = err
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("collect %d messages on %q: timed out: %v", want, subject, lastErr)
	return nil
}

func tryCollectNATSMessages(url, subject string, want int, perFetchTimeout time.Duration) ([][]byte, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return nil, err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), perFetchTimeout*time.Duration(want+1))
	defer cancel()

	stream, err := js.StreamNameBySubject(ctx, subject)
	if err != nil {
		return nil, fmt.Errorf("stream for subject %q: %w", subject, err)
	}
	cons, err := js.OrderedConsumer(ctx, stream, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		return nil, fmt.Errorf("ordered consumer on %q: %w", subject, err)
	}

	var msgs [][]byte
	for len(msgs) < want {
		msg, err := cons.Next(jetstream.FetchMaxWait(perFetchTimeout))
		if err != nil {
			return msgs, err
		}
		msgs = append(msgs, msg.Data())
	}
	return msgs, nil
}

// TestBridgePostgresTwoBEEsSharedTopicProduceDistinctEvents is the direct
// regression test for the shared-topic gap in postgres/scanner's
// EventElementIDShortPath: two distinct BasicEventElements that share one
// destination messageTopic but observe different targets must produce two
// distinct routed events, not collapse into one.
//
// The collapse question only arises when ONE event matches BOTH registrations:
// emitChange deduplicates per (messageTopic, messageBroker, BEE path), so a
// weakened dedup key can only be caught by an event whose fan-out contains two
// distinct BEEs sharing a destination. The seed is built for exactly that —
// EventA observes PropA, EventB observes the whole Submodel — so the single
// PropA mutation below matches both (Index.Lookup walks the change path's
// ancestors, and the empty path registered by a submodel-scoped observer is
// the last of them; see internal/route/index.go's Lookup docs).
//
// The trap to avoid: PostgreSQL's per-element differential events do set
// SubmodelEvent.ElementIDShortPath, so Route takes the path-scoped
// Index.Lookup(submodelID, changePath) branch instead of falling back to
// Index.LookupSubmodel. Two BEEs observing two *sibling* Properties therefore
// never share an event — one mutation each would yield two messages that each
// come from a single-registration fan-out, and this test would pass without
// ever exercising the dedup it exists for. The router-level counterpart with a
// path-less event is internal/route/router_perspective_test.go's
// TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSources.
func TestBridgePostgresTwoBEEsSharedTopicProduceDistinctEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	setupBridgeSchema(ctx, t, pool)

	natsURL := itest.StartNATS(ctx, t)

	const sharedTopic = "bee.itest.shared"

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	cfg := &config.Config{
		Source: config.SourceConfig{
			Type:             config.SourcePostgreSQL,
			Entity:           config.EntitySubmodel,
			URI:              conns.QueryURI,
			IdentityIndexDir: t.TempDir(),
		},
		Sink:       config.SinkConfig{Type: config.SinkNATS, URL: natsURL, Topic: "bridge-pg-itest-default"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS, Topic: "bridge-pg-itest-checkpoints"},
		Encoding:   config.EncodingJSON,
	}

	runCtx, stop := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	go watchRun(t, runCtx, cfg, logger, errCh)
	t.Cleanup(func() {
		stop()
		select {
		case <-errCh:
		case <-time.After(15 * time.Second):
		}
	})

	// The pipeline source's replication slot is created synchronously inside
	// run()'s postgres-specific pgSubmodel.New call, using the
	// "_bridge"-suffixed slot name (distinct from both the plain default slot
	// a separately-running cmd/adapter instance would use, and the
	// "_maintainer"-suffixed slot the index maintainer uses) — see
	// awaitSlotExists's doc comment for why waiting for its existence is
	// sufficient to guarantee the mutation below is captured.
	awaitSlotExists(ctx, t, pool, pgSubmodel.DefaultSlotName+"_bridge", 60*time.Second)

	// A single mutation of PropA (id 10, seeded in setupBridgeSchema): it must
	// fan out to EventA (observing PropA) and EventB (observing the Submodel),
	// which share one messageTopic.
	if _, err := pool.Exec(ctx, `UPDATE property_element SET value_text = 'updated-a' WHERE id = 10`); err != nil {
		t.Fatalf("update PropA: %v", err)
	}

	msgs := collectNATSMessages(t, natsURL, sharedTopic, 2, 90*time.Second)
	if len(msgs) != 2 {
		t.Fatalf("got %d messages on %q, want exactly 2 (no collapse)", len(msgs), sharedTopic)
	}

	gotSources := make(map[string]bool, 2)
	for i, raw := range msgs {
		var p event.IDTAEventPayload
		if err := json.Unmarshal(raw, &p); err != nil {
			t.Fatalf("decode message %d: %v", i, err)
		}
		if p.Source == nil {
			t.Fatalf("message %d: source is nil, want a reference to the observing BasicEventElement", i)
		}
		src := event.ObservableReferenceID(p.Source)
		gotSources[src] = true
	}

	wantSources := map[string]bool{
		"urn:sm:bridge-itest/EventA": true,
		"urn:sm:bridge-itest/EventB": true,
	}
	if len(gotSources) != 2 || !gotSources["urn:sm:bridge-itest/EventA"] || !gotSources["urn:sm:bridge-itest/EventB"] {
		t.Errorf("source references = %v, want exactly %v (one message per BEE, not collapsed)", gotSources, wantSources)
	}

	// The default (unrouted) subject must stay untouched: both BEEs claim
	// this submodel via their own messageTopic, so nothing falls through to
	// the bridge's default sink subject.
	count, err := streamMessageCount(natsURL, cfg.Sink.Topic)
	if err != nil {
		t.Fatalf("default subject stream: %v", err)
	}
	if count != 0 {
		t.Errorf("default subject carries %d messages, want 0", count)
	}

	stop()
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run = %v, want nil or context.Canceled", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for bridge to stop")
	}
}

// TestBridgePostgresPipelineSourceDoesNotCollideWithAdapterSlot is the direct
// regression test for the final-whole-branch-review finding: the
// documented deployment topology (`up.sh --source postgresql --sink nats
// --bridge`) runs the postgres adapter overlay (aas-adapter-submodel) AND the
// bridge overlay against the SAME database. Before this fix, both processes'
// submodel sources called wiring.NewSource -> newPostgresSource ->
// pgSubmodel.New with no SlotName/PublicationName override, so both claimed
// the identical default replication slot (pgSubmodel.DefaultSlotName) and the
// second one to attempt START_REPLICATION would crash-loop.
//
// This test simulates the adapter side directly (pgSubmodel.New with the
// plain default Config, exactly what wiring.newPostgresSource does — see
// internal/wiring/wiring.go's newPostgresSource, which this test deliberately
// does NOT call through cmd/bridge/wiring.go, so it is independent proof, not
// circular with the code under test) and then starts the real bridge via
// run() against the same database. If the bridge's pipeline source used the
// same default slot, pgSubmodel.New would fail inside run() (CreateSlot on an
// already-existing slot fails) and run() would return a "build source" error
// before ever reaching maintainer.Ready(). Asserting that the bridge instead
// starts cleanly AND that its own "_bridge"-suffixed slot appears, while the
// simulated adapter's default-named slot remains present and untouched, is
// live-DB proof that the two consumers no longer collide.
func TestBridgePostgresPipelineSourceDoesNotCollideWithAdapterSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	conns := itest.StartPostgres(ctx, t)
	pool, err := pgxpool.New(ctx, conns.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	setupBridgeSchema(ctx, t, pool)

	natsURL := itest.StartNATS(ctx, t)

	// Simulate a separately-running cmd/adapter instance for the same
	// SOURCE_TYPE=postgresql SOURCE_ENTITY=submodel configuration: this is
	// exactly what internal/wiring.newPostgresSource's EntitySubmodel case
	// constructs (no SlotName/PublicationName override), which is by design
	// left unchanged by this fix.
	adapterSource, err := pgSubmodel.New(ctx, pgSubmodel.Config{
		URI:      conns.QueryURI,
		IndexDir: t.TempDir(),
		Logger:   slog.Default(),
	})
	if err != nil {
		t.Fatalf("simulated adapter source: %v", err)
	}
	defer adapterSource.Close()
	awaitSlotExists(ctx, t, pool, pgSubmodel.DefaultSlotName, 60*time.Second)

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	cfg := &config.Config{
		Source: config.SourceConfig{
			Type:             config.SourcePostgreSQL,
			Entity:           config.EntitySubmodel,
			URI:              conns.QueryURI,
			IdentityIndexDir: t.TempDir(),
		},
		Sink:       config.SinkConfig{Type: config.SinkNATS, URL: natsURL, Topic: "bridge-pg-itest-collision-default"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS, Topic: "bridge-pg-itest-collision-checkpoints"},
		Encoding:   config.EncodingJSON,
	}

	runCtx, stop := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	go watchRun(t, runCtx, cfg, logger, errCh)
	t.Cleanup(func() {
		stop()
		select {
		case <-errCh:
		case <-time.After(15 * time.Second):
		}
	})

	// If this ever times out because the bridge crash-looped on a
	// slot-already-active error, that is exactly the bug this test guards
	// against — check errCh below for the actual failure.
	select {
	case err := <-errCh:
		t.Fatalf("bridge exited before its slot appeared (want it to stay up alongside the simulated adapter): %v", err)
	case <-time.After(200 * time.Millisecond):
		// run() is still going; proceed to wait for its slot.
	}
	awaitSlotExists(ctx, t, pool, pgSubmodel.DefaultSlotName+"_bridge", 60*time.Second)

	// The simulated adapter's slot must still be exactly the plain default —
	// unaffected by the bridge's fix, and not stolen or dropped by it.
	var adapterSlotStillDefault bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`,
		pgSubmodel.DefaultSlotName,
	).Scan(&adapterSlotStillDefault); err != nil {
		t.Fatalf("check adapter slot: %v", err)
	}
	if !adapterSlotStillDefault {
		t.Fatal("simulated adapter's default-named slot disappeared while the bridge was running")
	}

	stop()
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("run = %v, want nil or context.Canceled", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for bridge to stop")
	}
}
