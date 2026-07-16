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
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Testcontainers-based PostgreSQL + BaSyx Go harness for the matrix cells
// (#109). Mirrors docker-compose.database.postgres.yml (#137) and the
// bringup gotchas in docs/knowledge/findings/postgresql/stack-bringup-blocker.md,
// but boots in strict sequence instead of compose's depends_on: this is what
// closes the CreatePublication-vs-migration race documented in
// docs/knowledge/findings/postgresql/adapter-overlay-schema-race.md — the
// adapter binary is only built/started after GET /shells confirms the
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
	basyxGoVersion   = "1.0.0-rc.6"
	pgUser           = "postgres"
	pgPassword       = "postgres"
	pgDB             = "aas-env"
	pgNetworkAlias   = "postgresql"
	basyxGoPort      = "8082/tcp"
	keyContainerPath = "/keys/rsa-key.pem"
)

// pgInfra bundles the live host-reachable endpoints a PostgreSQL matrix
// cell drives.
type pgInfra struct {
	postgresHostURI string // host-reachable query DSN, sslmode=disable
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
func startPostgresInfra(ctx context.Context, t *testing.T) pgInfra {
	t.Helper()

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
		),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections"),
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
	brokersJoined := strings.Join(brokers, ",")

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

	envC, err := testcontainers.Run(ctx,
		"eclipsebasyx/aasenvironment-go:"+basyxGoVersion,
		testcontainers.WithExposedPorts(basyxGoPort),
		network.WithNetwork(nil, nw),
		testcontainers.WithCmd("/app/aasenvironmentservice"),
		testcontainers.WithEnv(mergeEnv(pgEnv, map[string]string{
			"SERVER_PORT":                         "8082",
			"JWS_PRIVATEKEYPATH":                  keyContainerPath,
			"ABAC_ENABLED":                        "false",
			"GENERAL_AASREGISTRYINTEGRATION":      "false",
			"GENERAL_SUBMODELREGISTRYINTEGRATION": "false",
			"GENERAL_DISCOVERYINTEGRATION":        "false",
		})),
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

	return pgInfra{
		postgresHostURI: postgresHostURI,
		brokers:         brokersJoined,
		basyxURL:        fmt.Sprintf("http://%s:%s", envHost, envPort.Port()),
	}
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
// which its Config.Source construction (CreatePublication/
// EnsureReplicaIdentityFull/CreateSlot, see internal/source/postgres/*/adapter.go)
// has already completed. Without this, cmd.Start() returns as soon as the OS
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
	runCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(runCtx, bin)
	cmd.Env = []string{
		"SOURCE_TYPE=postgresql",
		"SOURCE_ENTITY=" + entity,
		"SOURCE_URI=" + in.postgresHostURI,
		"SINK_TYPE=kafka",
		"SINK_URL=" + in.brokers,
		"SINK_TOPIC=" + topic,
		"CHECKPOINT_TYPE=kafka",
		"CHECKPOINT_TOPIC=" + cpTopic,
		"PAYLOAD_ENCODING=json",
		"LOG_LEVEL=info",
	}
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
	waitForAdapterStarted(t, p, entity)
	return p
}

// waitForAdapterStarted blocks until p's stderr contains the "adapter
// starting" log line main.go/wiring.go emit only after source construction
// (publication + replication slot setup for postgres sources) has succeeded,
// or the process exits first, or timeout elapses.
func waitForAdapterStarted(t *testing.T, p *adapterProc, entity string) {
	t.Helper()
	const marker = `"msg":"adapter starting"`
	deadline := time.Now().Add(20 * time.Second)
	for {
		p.mu.Lock()
		out := p.stderr.String()
		done := p.done
		p.mu.Unlock()
		if strings.Contains(out, marker) {
			return
		}
		if done {
			t.Fatalf("matrix: postgres adapter (%s) exited before logging startup\nstderr: %s", entity, p.stderrForDiagnostics())
		}
		if time.Now().After(deadline) {
			t.Fatalf("matrix: postgres adapter (%s) did not log startup within 20s\nstderr: %s", entity, p.stderrForDiagnostics())
		}
		time.Sleep(50 * time.Millisecond)
	}
}
