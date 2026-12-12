//go:build integration

package matrix

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Testcontainers-based PostgreSQL + BaSyx Go harness for the matrix cells.
// Mirrors docker-compose.database.postgres.yml and its bringup gotchas,
// but boots in strict sequence instead of compose's
// depends_on: this is what closes the publication-vs-migration race —
// the adapter binary is only built/started after GET /shells confirms the
// schema migration has already run.
//
// Deviates from the compose stack in one deliberate way: the RSA signing
// key is generated in-process (crypto/rsa) and injected via
// testcontainers.WithFiles instead of a separate basyx-keygen-go container
// writing into a shared named volume. Same goal (a 0644 dev-only key
// readable by the distroless nonroot uid 65532 aas-environment-go runs as),
// simpler mechanism — no bind-mount Windows/WSL permission risk, no volume
// lifecycle to manage.

const (
	basyxGoVersion   = "1.1.6"
	pgUser           = "postgres"
	pgPassword       = "postgres"
	pgDB             = "aas-env"
	pgNetworkAlias   = "postgresql"
	pgReplicaAlias   = "postgresql-replica"
	basyxGoPort      = "8082/tcp"
	keyContainerPath = "/keys/rsa-key.pem"
)

// pgStack bundles the broker-free half of the PostgreSQL harness: the
// database plus the BaSyx Go environment in front of it.
type pgStack struct {
	postgresHostURI string // host-reachable query DSN, sslmode=disable
	replicaHostURI  string // host-reachable DSN of the adapter's replica database
	basyxURL        string // host base URL for the BasyxAPI helper
	// brokers is set only when withGoOutboxKafka started a Kafka on the
	// stack's network; startPostgresInfra then reuses it instead of starting
	// a second, host-only broker.
	brokers string
}

// goOutboxTopic is where BaSyx Go's event outbox publishes under
// withGoOutboxKafka — the same topic as the compose overlay
// docker-compose.postgres-outbox.yml, so evidence from both reads alike.
const goOutboxTopic = "basyx-outbox-events"

// pgStackConfig collects the optional shaping startPostgresStack accepts.
type pgStackConfig struct {
	goOutboxKafka bool
}

type pgStackOption func(*pgStackConfig)

// withGoOutboxKafka turns on BaSyx Go's own event outbox with a Kafka sink,
// so one stack carries both event mechanisms at once: the outbox, written in
// the model transaction, and the CDC adapter reading the WAL. It mirrors
// withBasyxKafkaEventing on the MongoDB side and the environment of
// docker-compose.postgres-outbox.yml.
//
// The outbox publishes from inside the network, so Kafka is started on the
// stack's network, before the AAS environment, and its topic is created up
// front: a case that observes nothing must be distinguishable from one whose
// topic did not exist yet.
func withGoOutboxKafka() pgStackOption {
	return func(c *pgStackConfig) { c.goOutboxKafka = true }
}

// pgInfra bundles the live host-reachable endpoints a PostgreSQL matrix
// cell drives.
type pgInfra struct {
	postgresHostURI string // host-reachable query DSN, sslmode=disable
	replicaHostURI  string // host-reachable DSN of the adapter's replica database
	brokers         string // host bootstrap-servers (comma-joined) for kafka-go
	basyxURL        string // host base URL for the BasyxAPI helper
}

// generateDevRSAKeyPEM returns a freshly generated 2048-bit RSA private key,
// PKCS#1-DER-encoded and PEM-wrapped — the format aas-environment-go's
// JWS_PRIVATEKEYPATH expects. Dev/test-only; ABAC is disabled on the
// container so the key is never used to authorize anything.
func generateDevRSAKeyPEM(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("matrix: generate RSA key: %v", err)
	}
	der := x509.MarshalPKCS1PrivateKey(key)
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: der})
}

// startPostgresInfra boots PostgreSQL (wal_level=logical) + Kafka + the
// BaSyx Go stack (schema migration, then the AAS environment) on a shared
// Docker network, and returns the host-reachable endpoints. All containers
// are torn down via t.Cleanup.
func startPostgresInfra(ctx context.Context, t *testing.T, opts ...pgStackOption) pgInfra {
	t.Helper()

	stack := startPostgresStack(ctx, t, opts...)
	if stack.brokers != "" {
		return pgInfra{
			postgresHostURI: stack.postgresHostURI,
			replicaHostURI:  stack.replicaHostURI,
			brokers:         stack.brokers,
			basyxURL:        stack.basyxURL,
		}
	}

	return pgInfra{
		postgresHostURI: stack.postgresHostURI,
		replicaHostURI:  stack.replicaHostURI,
		brokers:         startHostKafka(ctx, t),
		basyxURL:        stack.basyxURL,
	}
}

// startHostKafka starts a host-reachable Kafka broker, torn down via
// t.Cleanup, and returns its comma-joined bootstrap servers.
func startHostKafka(ctx context.Context, t *testing.T) string {
	t.Helper()
	kafkaC, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0")
	if err != nil {
		t.Fatalf("matrix: start kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := kafkaC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate kafka: %v", err)
		}
	})
	brokers, err := kafkaC.Brokers(ctx)
	if err != nil {
		t.Fatalf("matrix: kafka brokers: %v", err)
	}
	return strings.Join(brokers, ",")
}

// startPostgresStack boots PostgreSQL (wal_level=logical) + the BaSyx Go
// stack (schema migration, then the AAS environment) on a shared Docker
// network — everything startPostgresInfra provides except Kafka.
//
// The bridge cells publish to NATS and never touch Kafka, and on this
// machine container pressure is a documented stability problem (the
// StartNetwork panic under Rancher/WSL, see the development notes "Known environment
// quirks"), so an unused broker container is a cost worth avoiding. Kafka
// therefore lives in startPostgresInfra, which keeps its original signature
// so the adapter cells are unaffected.
//
// withGoOutboxKafka is the one exception: BaSyx Go's outbox publishes from
// inside the network, so that option starts Kafka here, on the stack's
// network, and startPostgresInfra reuses it.
func startPostgresStack(ctx context.Context, t *testing.T, opts ...pgStackOption) pgStack {
	t.Helper()

	var cfg pgStackConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("matrix: create network: %v", err)
	}
	t.Cleanup(func() {
		if err := nw.Remove(context.Background()); err != nil {
			t.Logf("matrix: remove network: %v", err)
		}
	})

	pgC, err := testcontainers.Run(ctx, "postgres:16",
		testcontainers.WithExposedPorts("5432/tcp"),
		network.WithNetwork([]string{pgNetworkAlias}, nw),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_USER":     pgUser,
			"POSTGRES_PASSWORD": pgPassword,
			"POSTGRES_DB":       pgDB,
		}),
		testcontainers.WithCmd("postgres",
			"-c", "wal_level=logical",
			"-c", "max_replication_slots=10",
			"-c", "max_wal_senders=10",
			// Mirrors the shipped stack's bound on slot retention. Generous
			// enough that a matrix cell never reaches it.
			"-c", "max_slot_wal_keep_size=2GB",
		),
		// The occurrence count is load-bearing. The postgres entrypoint boots a
		// temporary server to run the initdb scripts, logs "ready to accept
		// connections", shuts it down, and only then starts the real one — so
		// the FIRST occurrence is a server that is about to disappear. Waiting
		// on it hands back a container whose next connection is refused.
		// startPostgresInfra never saw this because tckafka.Run happened to sit
		// between postgres and basyx-config-go and absorbed the gap; the
		// Kafka-free startPostgresStack fails on it immediately, with
		// basyx-config-go exiting 1 on "connection refused".
		testcontainers.WithWaitStrategy(
			wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("matrix: start postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := pgC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate postgres: %v", err)
		}
	})
	pgHost, err := pgC.Host(ctx)
	if err != nil {
		t.Fatalf("matrix: postgres host: %v", err)
	}
	pgPort, err := pgC.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatalf("matrix: postgres mapped port: %v", err)
	}
	postgresHostURI := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
		pgUser, pgPassword, pgHost, pgPort.Port(), pgDB)

	keyPEM := generateDevRSAKeyPEM(t)
	keyFile := func() testcontainers.ContainerFile {
		return testcontainers.ContainerFile{
			Reader:            bytes.NewReader(keyPEM),
			ContainerFilePath: keyContainerPath,
			FileMode:          0o644,
		}
	}

	pgEnv := map[string]string{
		"POSTGRES_HOST":     pgNetworkAlias,
		"POSTGRES_PORT":     "5432",
		"POSTGRES_USER":     pgUser,
		"POSTGRES_PASSWORD": pgPassword,
		"POSTGRES_DBNAME":   pgDB,
	}

	// basyx-config-go runs the schema migration to completion, then exits.
	// wait.ForExit blocks Run until the container stops; the explicit
	// State/ExitCode check below turns a failed migration into a clear test
	// failure instead of a downstream aas-environment-go crash-loop.
	configC, err := testcontainers.Run(ctx,
		"eclipsebasyx/basyxconfigurationservice-go:"+basyxGoVersion,
		network.WithNetwork(nil, nw),
		testcontainers.WithEnv(pgEnv),
		testcontainers.WithFiles(keyFile()),
		testcontainers.WithWaitStrategy(
			wait.ForExit().WithExitTimeout(60*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("matrix: run basyx-config-go: %v", err)
	}
	t.Cleanup(func() {
		if err := configC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate basyx-config-go: %v", err)
		}
	})
	state, err := configC.State(ctx)
	if err != nil {
		t.Fatalf("matrix: basyx-config-go state: %v", err)
	}
	if state.ExitCode != 0 {
		logs, _ := configC.Logs(ctx)
		logBytes, _ := io.ReadAll(logs)
		t.Fatalf("matrix: basyx-config-go migration exited %d\nlogs: %s", state.ExitCode, logBytes)
	}

	replicaHostURI := startPostgresReplica(ctx, t, nw)

	envVars := mergeEnv(pgEnv, map[string]string{
		"SERVER_PORT":                         "8082",
		"JWS_PRIVATEKEYPATH":                  keyContainerPath,
		"ABAC_ENABLED":                        "false",
		"GENERAL_AASREGISTRYINTEGRATION":      "false",
		"GENERAL_SUBMODELREGISTRYINTEGRATION": "false",
		"GENERAL_DISCOVERYINTEGRATION":        "false",
	})
	var brokers string
	if cfg.goOutboxKafka {
		brokers = startNetworkedKafka(ctx, t, nw)
		createKafkaTopic(t, brokers, goOutboxTopic)
		envVars = mergeEnv(envVars, map[string]string{
			"BASYX_EVENTING_ENABLED":        "true",
			"BASYX_EVENTING_FORMAT":         "cloudevents",
			"BASYX_EVENTING_SINKS":          "kafka",
			"BASYX_EVENTING_OUTBOX_ENABLED": "true",
			"BASYX_EVENTING_KAFKA_BROKERS":  kafkaInternal,
			"BASYX_EVENTING_KAFKA_TOPIC":    goOutboxTopic,
		})
	}

	envC, err := testcontainers.Run(ctx,
		"eclipsebasyx/aasenvironment-go:"+basyxGoVersion,
		testcontainers.WithExposedPorts(basyxGoPort),
		network.WithNetwork(nil, nw),
		testcontainers.WithCmd("/app/aasenvironmentservice"),
		testcontainers.WithEnv(envVars),
		testcontainers.WithFiles(keyFile()),
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/shells").
				WithPort(basyxGoPort).
				WithStatusCodeMatcher(func(s int) bool { return s == http.StatusOK }).
				WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("matrix: start aas-environment-go: %v", err)
	}
	t.Cleanup(func() {
		if err := envC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate aas-environment-go: %v", err)
		}
	})
	envHost, err := envC.Host(ctx)
	if err != nil {
		t.Fatalf("matrix: aas-environment-go host: %v", err)
	}
	envPort, err := envC.MappedPort(ctx, basyxGoPort)
	if err != nil {
		t.Fatalf("matrix: aas-environment-go mapped port: %v", err)
	}

	return pgStack{
		postgresHostURI: postgresHostURI,
		replicaHostURI:  replicaHostURI,
		basyxURL:        fmt.Sprintf("http://%s:%s", envHost, envPort.Port()),
		brokers:         brokers,
	}
}

// startNetworkedKafka starts Kafka on nw under the alias kafkaNetworkAL, so a
// container on nw reaches it at kafkaInternal while the host drains it at the
// returned bootstrap address. See kafkaInternal for why the alias resolves.
func startNetworkedKafka(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork) string {
	t.Helper()
	kafkaC, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0",
		network.WithNetwork([]string{kafkaNetworkAL}, nw))
	if err != nil {
		t.Fatalf("matrix: start networked kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := kafkaC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate kafka: %v", err)
		}
	})
	brokers, err := kafkaC.Brokers(ctx)
	if err != nil {
		t.Fatalf("matrix: kafka brokers: %v", err)
	}
	return strings.Join(brokers, ",")
}

// startPostgresReplica boots the adapter's replica: a PostgreSQL instance of
// its own on nw, migrated by the configuration service of the same BaSyx Go
// version as the primary — the adapter refuses to run on a mismatch. It
// returns the host DSN. Processes run one after another in a cell share it,
// together with their slot; two at once would each need their own database.
func startPostgresReplica(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork) string {
	t.Helper()
	c, err := testcontainers.Run(ctx, "postgres:16",
		testcontainers.WithExposedPorts("5432/tcp"),
		network.WithNetwork([]string{pgReplicaAlias}, nw),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_USER":     pgUser,
			"POSTGRES_PASSWORD": pgPassword,
			"POSTGRES_DB":       pgDB,
		}),
		testcontainers.WithCmd("postgres", "-c", "wal_level=minimal", "-c", "max_wal_senders=0"),
		// Second occurrence: see the primary above.
		testcontainers.WithWaitStrategy(
			wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("matrix: start postgres replica: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate postgres replica: %v", err)
		}
	})
	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("matrix: replica host: %v", err)
	}
	port, err := c.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatalf("matrix: replica mapped port: %v", err)
	}

	cfgC, err := testcontainers.Run(ctx,
		"eclipsebasyx/basyxconfigurationservice-go:"+basyxGoVersion,
		network.WithNetwork(nil, nw),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_HOST":     pgReplicaAlias,
			"POSTGRES_PORT":     "5432",
			"POSTGRES_USER":     pgUser,
			"POSTGRES_PASSWORD": pgPassword,
			"POSTGRES_DBNAME":   pgDB,
		}),
		testcontainers.WithWaitStrategy(wait.ForExit().WithExitTimeout(120*time.Second)),
	)
	if err != nil {
		t.Fatalf("matrix: migrate replica: %v", err)
	}
	t.Cleanup(func() { _ = cfgC.Terminate(context.Background()) })
	if state, err := cfgC.State(ctx); err != nil || state.ExitCode != 0 {
		logs, _ := cfgC.Logs(ctx)
		b, _ := io.ReadAll(logs)
		t.Fatalf("matrix: replica migration failed (%v), logs: %s", err, b)
	}
	return fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", pgUser, pgPassword, host, port.Port(), pgDB)
}

// mergeEnv returns a new map containing all entries of base overridden/
// extended by extra.
func mergeEnv(base, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

// startPostgresAdapter runs the adapter binary with SOURCE_TYPE=postgresql
// against in, tailing entity ("aas" / "submodel" / "conceptdescription")
// into topic. Mirrors startAdapter in integration_harness_test.go, which
// hardcodes SOURCE_TYPE=mongodb — kept as a separate function rather than
// parameterizing startAdapter, since the two backends' env var shapes
// diverge (SOURCE_DATABASE/SOURCE_COLLECTION vs. a bare SOURCE_URI).
//
// It blocks until the adapter has logged "adapter starting" — the point at
// which its source construction (publication, REPLICA IDENTITY, and the
// replica's cold start that creates the slot) has already completed. Without this, cmd.Start() returns as soon as the OS
// has forked the process, but the freshly exec'd binary still has to load and
// run several round-trip SQL statements before its replication slot exists.
// A caller that starts mutating BaSyx immediately in that window can win the
// race: the write commits (and BaSyx/Postgres are otherwise perfectly healthy)
// before the slot's consistent point, and logical replication does not stream
// changes from before a slot's creation — the change is not delayed, it is
// unrecoverably lost, and no test assertion can tell the difference from the
// adapter simply doing nothing. Observed empirically: the AAS smoke test
// failed 3/3 runs with zero Kafka messages produced (not even a
// checkpoint-only item) until this wait was added.
func startPostgresAdapter(ctx context.Context, t *testing.T, bin string, in pgInfra, entity, topic, cpTopic string) *adapterProc {
	t.Helper()
	return startPostgresAdapterSink(ctx, t, bin, in.postgresHostURI, in.replicaHostURI, entity, map[string]string{
		"SINK_TYPE":        "kafka",
		"SINK_URL":         in.brokers,
		"SINK_TOPIC":       topic,
		"CHECKPOINT_TYPE":  "kafka",
		"CHECKPOINT_TOPIC": cpTopic,
	})
}

// startPostgresAdapterSink is startPostgresAdapter with the sink half of the
// config supplied by the caller, the PostgreSQL counterpart of
// startAdapterSink. It takes the two DSNs rather than a pgInfra so a cell on a
// Kafka-free startPostgresStack can use it.
//
// The startup marker is matched as a prefix: the http sink runs the eventing
// pipeline, which logs "adapter starting (eventing)" instead.
func startPostgresAdapterSink(ctx context.Context, t *testing.T, bin, postgresURI, replicaURI, entity string, sinkEnv map[string]string) *adapterProc {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(runCtx, bin)
	cmd.Env = flattenEnv(mergeEnv(map[string]string{
		"SOURCE_TYPE":        "postgresql",
		"SOURCE_ENTITY":      entity,
		"SOURCE_URI":         postgresURI,
		"SOURCE_REPLICA_URI": replicaURI,
		"PAYLOAD_ENCODING":   "json",
		"LOG_LEVEL":          "info",
	}, sinkEnv))
	p := &adapterProc{
		cmd:    cmd,
		stderr: &bytes.Buffer{},
		cancel: cancel,
		doneCh: make(chan error, 1),
	}
	cmd.Stderr = lockedWriter{buf: p.stderr, mu: &p.mu}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("matrix: start postgres adapter (%s): %v", entity, err)
	}
	t.Cleanup(p.stop)
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.done = true
		p.exitErr = err
		p.mu.Unlock()
		p.doneCh <- err
	}()
	waitForLogMarker(t, p, `"msg":"adapter starting`, 20*time.Second,
		fmt.Sprintf("postgres adapter (%s)", entity))
	return p
}

// startPostgresBridge runs the bridge binary with SOURCE_TYPE=postgresql
// against stack, routing BasicEventElement-matched events to NATS. Mirrors
// startBridge (integration_harness_test.go), which hardcodes
// SOURCE_TYPE=mongodb, and startPostgresAdapter above.
//
// extraEnv is overlaid last, so a caller can add EVENT_PERSPECTIVE=observable
// without a second constructor.
//
// It blocks until the bridge has logged "route index ready". That marker, not
// "bridge starting", is the correct barrier: wiring.go logs "bridge starting"
// while the maintainer's initial scan is still running, and only after
// maintainer.Ready() fires does the pipeline source begin consuming. The same
// reasoning as for the PostgreSQL adapter applies with full force (see the
// comment on startPostgresAdapter): logical replication does not stream
// changes from before a slot's consistent point, so a BaSyx write that the
// test issues too early is unrecoverably lost, not delayed — and no test
// assertion can distinguish that from the bridge routing nothing.
//
// The bridge's slot name is fixed (aas_replica_bridge, internal/wiring), and
// its replica database is the stack's, so two bridge processes against the
// same stack at once collide. A caller that needs two concurrently must give
// each its own startPostgresStack; one after another they share slot and
// replica.
func startPostgresBridge(ctx context.Context, t *testing.T, bin string, stack pgStack, natsURL, eventSubject, cpSubject string, extraEnv map[string]string) *bridgeProc {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(runCtx, bin)
	cmd.Env = flattenEnv(mergeEnv(map[string]string{
		"SOURCE_TYPE":           "postgresql",
		"SOURCE_ENTITY":         "submodel",
		"SOURCE_URI":            stack.postgresHostURI,
		"SOURCE_REPLICA_URI":    stack.replicaHostURI,
		"SINK_TYPE":             "nats",
		"SINK_URL":              natsURL,
		"SINK_TOPIC":            eventSubject,
		"CHECKPOINT_TYPE":       "nats",
		"CHECKPOINT_TOPIC":      cpSubject,
		"PAYLOAD_ENCODING":      "json",
		"INDEX_CHECKPOINT_PATH": filepath.Join(t.TempDir(), "bridge-index-cp"),
		"LOG_LEVEL":             "info",
	}, extraEnv))
	p := &bridgeProc{
		cmd:    cmd,
		stderr: &bytes.Buffer{},
		cancel: cancel,
		doneCh: make(chan error, 1),
	}
	cmd.Stderr = lockedWriter{buf: p.stderr, mu: &p.mu}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("matrix: start postgres bridge: %v", err)
	}
	t.Cleanup(p.stop)
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.done = true
		p.exitErr = err
		p.mu.Unlock()
		p.doneCh <- err
	}()
	// The initial BEE scan plus two replication-slot setups take noticeably
	// longer than the adapter's single slot, hence the wider budget.
	waitForLogMarker(t, p, `"msg":"route index ready"`, 60*time.Second, "postgres bridge")
	return p
}

// logMarkerWaiter is the slice of adapterProc/bridgeProc that waitForLogMarker
// needs: a mutex-guarded stderr snapshot plus liveness.
type logMarkerWaiter interface {
	stderrSnapshot() string
	hasExited() bool
	stderrForDiagnostics() string
}

// waitForLogMarker blocks until p's stderr contains marker, the process exits
// first, or timeout elapses. what names the process in failure messages.
//
// Both process types use it as a startup barrier for a marker their wiring
// emits only after source construction (publication + replication slot setup
// for postgres sources) has succeeded. Without it, cmd.Start() returns as soon
// as the OS has forked the process, but the freshly exec'd binary still has to
// run several round-trip SQL statements before its replication slot exists. A
// caller that starts mutating BaSyx in that window can win the race: the write
// commits (and BaSyx/Postgres are otherwise perfectly healthy) before the
// slot's consistent point, and logical replication does not stream changes
// from before a slot's creation — the change is not delayed, it is
// unrecoverably lost, and no test assertion can tell the difference from the
// process simply doing nothing. Observed empirically: the AAS smoke
// test failed 3/3 runs with zero Kafka messages produced (not even a
// checkpoint-only item) until this wait was added.
func waitForLogMarker(t *testing.T, p logMarkerWaiter, marker string, timeout time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if strings.Contains(p.stderrSnapshot(), marker) {
			return
		}
		if p.hasExited() {
			t.Fatalf("matrix: %s exited before logging %s\nstderr: %s", what, marker, p.stderrForDiagnostics())
		}
		if time.Now().After(deadline) {
			t.Fatalf("matrix: %s did not log %s within %s\nstderr: %s", what, marker, timeout, p.stderrForDiagnostics())
		}
		time.Sleep(50 * time.Millisecond)
	}
}
