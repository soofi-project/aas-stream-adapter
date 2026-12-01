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
	"github.com/soofi-project/aas-stream-adapter/internal/wiring"
)

const bridgeSlot = "aas_replica_bridge"

// bridgeSubmodel is one submodel with two top-level Properties (PropA, PropB)
// and two BasicEventElements addressed at the SAME messageTopic: EventA
// observes PropA, EventB observes the whole Submodel, so a change to PropA
// reaches both. Two distinct BEEs sharing a destination must not collapse into
// one routed event. PropB carries no observer; it is the sibling the
// submodel-scoped EventB could over-match.
func bridgeSubmodel(id, topic string) map[string]any {
	bee := func(idShort string, keys ...map[string]any) map[string]any {
		return map[string]any{
			"modelType":    "BasicEventElement",
			"idShort":      idShort,
			"observed":     map[string]any{"type": "ModelReference", "keys": keys},
			"direction":    "output",
			"state":        "on",
			"messageTopic": topic,
		}
	}
	smKey := map[string]any{"type": "Submodel", "value": id}
	return map[string]any{
		"modelType": "Submodel",
		"id":        id,
		"idShort":   "BridgeTest",
		"submodelElements": []any{
			itest.GoProperty("PropA", "initial-a"),
			itest.GoProperty("PropB", "initial-b"),
			bee("EventA", smKey, map[string]any{"type": "Property", "value": "PropA"}),
			bee("EventB", smKey),
		},
	}
}

func bridgePostgresConfig(st itest.BasyxGoStack, replicaURI, natsURL, prefix string) *config.Config {
	return &config.Config{
		Source: config.SourceConfig{
			Type:        config.SourcePostgreSQL,
			Entity:      config.EntitySubmodel,
			URI:         st.Primary.QueryURI,
			ReplicaURI:  replicaURI,
			ContentRead: config.ContentReadReplica,
		},
		Sink:       config.SinkConfig{Type: config.SinkNATS, URL: natsURL, Topic: prefix + "-default"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS, Topic: prefix + "-checkpoints"},
		Encoding:   config.EncodingJSON,
	}
}

// awaitSlotExists polls pg_replication_slots until slotName appears, or fails
// the test after timeout. A logical replication slot preserves WAL from the
// instant it is created (by the replica seed, synchronously inside the
// bridge's source construction), so once the slot exists a subsequent write is
// guaranteed to be captured even though nothing is consuming yet — this is
// what makes waiting for existence (not "active") sufficient and race-free.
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

// startBridge runs the bridge against cfg until the test ends.
func startBridge(ctx context.Context, t *testing.T, cfg *config.Config) (stop func(), errCh <-chan error) {
	t.Helper()
	return startBridgeLogged(ctx, t, cfg, slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug})))
}

// startBridgeLogged is startBridge with the caller's logger, for tests that
// wait on what the bridge logs.
func startBridgeLogged(ctx context.Context, t *testing.T, cfg *config.Config, logger *slog.Logger) (stop func(), errCh <-chan error) {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	ch := make(chan error, 1)
	go watchRun(t, runCtx, cfg, logger, ch)
	t.Cleanup(func() {
		cancel()
		select {
		case <-ch:
		case <-time.After(15 * time.Second):
		}
	})
	return cancel, ch
}

func awaitBridgeStop(t *testing.T, stop func(), errCh <-chan error) {
	t.Helper()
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

// startBridgeFallible is startBridgeLogged for a test that makes the bridge
// fail on purpose: run's early return is delivered on errCh instead of being
// reported by watchRun. requireRunning and awaitBridgeFailure read errCh.
func startBridgeFallible(ctx context.Context, t *testing.T, cfg *config.Config, logger *slog.Logger) (stop func(), errCh <-chan error) {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	ch := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		ch <- run(runCtx, cfg, logger)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
		}
	})
	return cancel, ch
}

// requireRunning fails the test if a bridge from startBridgeFallible has
// already returned.
func requireRunning(t *testing.T, errCh <-chan error) {
	t.Helper()
	select {
	case err := <-errCh:
		t.Fatalf("bridge run returned while the test was still running: %v", err)
	default:
	}
}

// awaitBridgeFailure waits up to timeout for a bridge from
// startBridgeFallible to return on its own, and returns its error. A nil
// error, a context.Canceled one or no return at all fails the test.
func awaitBridgeFailure(t *testing.T, errCh <-chan error, timeout time.Duration) error {
	t.Helper()
	select {
	case err := <-errCh:
		if err == nil || errors.Is(err, context.Canceled) {
			t.Fatalf("run = %v, want a failure", err)
		}
		return err
	case <-time.After(timeout):
		t.Fatalf("bridge still running %s after the failure was induced", timeout)
		return nil
	}
}

// TestBridgePostgresTwoBEEsSharedTopicProduceDistinctEvents is the
// regression test for the shared-topic gap in postgres/scanner's
// EventElementIDShortPath: two distinct BasicEventElements that share one
// messageTopic must each produce their own routed event for a change they both
// observe, told apart by their source reference. The router-level twin is
// internal/route/router_perspective_test.go's
// TestRoute_ChangeMode_TwoBEEsSameDestinationEmitDistinctSources.
func TestBridgePostgresTwoBEEsSharedTopicProduceDistinctEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	const smID, sharedTopic = "urn:sm:bridge-itest", "bee.itest.shared"
	if err := st.API.CreateSubmodel(bridgeSubmodel(smID, sharedTopic)); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, st.Primary.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	natsURL := itest.StartNATS(ctx, t)

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	cfg := bridgePostgresConfig(st, st.ReplicaURI, natsURL, "bridge-pg-itest")
	stop, errCh := startBridge(ctx, t, cfg)
	awaitSlotExists(ctx, t, pool, bridgeSlot, 120*time.Second)

	// A single mutation of PropA: it must fan out to EventA (observing PropA)
	// and EventB (observing the Submodel), which share one messageTopic.
	if err := st.API.PatchValue(smID, "PropA", "updated-a"); err != nil {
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
		gotSources[event.ObservableReferenceID(p.Source)] = true
	}
	if len(gotSources) != 2 || !gotSources[smID+"/EventA"] || !gotSources[smID+"/EventB"] {
		t.Errorf("source references = %v, want EventA and EventB (one message per BEE, not collapsed)", gotSources)
	}

	// Both BEEs claim this submodel via their own messageTopic, so nothing
	// falls through to the bridge's default subject.
	count, err := streamMessageCount(natsURL, cfg.Sink.Topic)
	if err != nil {
		t.Fatalf("default subject stream: %v", err)
	}
	if count != 0 {
		t.Errorf("default subject carries %d messages, want 0", count)
	}
	awaitBridgeStop(t, stop, errCh)
}

// TestBridgePostgresDoesNotCollideWithAdapter: the documented deployment
// topology runs the PostgreSQL adapter and the bridge against the same
// database. Each process has its own slot and its own replica database (a
// replica stands at one WAL position), so the bridge starts cleanly next to a
// running adapter and leaves the adapter's slot untouched.
//
// The adapter side is built through wiring.NewSource, exactly what
// cmd/adapter does, not through cmd/bridge's code under test.
func TestBridgePostgresDoesNotCollideWithAdapter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	if err := st.API.CreateSubmodel(bridgeSubmodel("urn:sm:bridge-collision", "bee.itest.collision")); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, st.Primary.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	natsURL := itest.StartNATS(ctx, t)

	adapterReplica := st.NewReplicaDatabase(ctx, t, "aas-env-adapter")
	adapterSource, err := wiring.NewSource(ctx, config.SourceConfig{
		Type: config.SourcePostgreSQL, Entity: config.EntitySubmodel,
		URI: st.Primary.QueryURI, ReplicaURI: adapterReplica, ContentRead: config.ContentReadReplica,
	}, slog.Default(), nil)
	if err != nil {
		t.Fatalf("adapter source: %v", err)
	}
	defer adapterSource.(interface{ Close() error }).Close()
	const adapterSlot = "aas_replica_submodel"
	awaitSlotExists(ctx, t, pool, adapterSlot, 60*time.Second)

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	stop, errCh := startBridge(ctx, t, bridgePostgresConfig(st, st.ReplicaURI, natsURL, "bridge-pg-itest-collision"))

	select {
	case err := <-errCh:
		t.Fatalf("bridge exited next to the adapter: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	awaitSlotExists(ctx, t, pool, bridgeSlot, 120*time.Second)

	var stillThere bool
	if err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`, adapterSlot,
	).Scan(&stillThere); err != nil {
		t.Fatalf("check adapter slot: %v", err)
	}
	if !stillThere {
		t.Fatal("the adapter's slot disappeared while the bridge was running")
	}
	awaitBridgeStop(t, stop, errCh)
}
