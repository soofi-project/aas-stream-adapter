//go:build integration

package itest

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
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// BasyxGoVersion is the pinned BaSyx Go Components release, kept equal to
// BASYX_GO_VERSION in deploy/compose/.env so a test never runs against a
// schema nobody deploys. The replica's schema is created by the
// configuration service of this same version, which is the invariant the
// adapter's schema guard enforces in production.
const BasyxGoVersion = "1.1.6"

const (
	basyxGoPGUser     = "postgres"
	basyxGoPGPassword = "postgres"
	// BasyxGoDatabase is the database BaSyx Go writes into, on the primary and
	// (as the replica's name) on the replica instance.
	BasyxGoDatabase = "aas-env"

	basyxGoPrimaryAlias = "postgresql"
	basyxGoReplicaAlias = "postgresql-replica"
	basyxGoEnvPort      = "8082/tcp"
	basyxGoKeyPath      = "/keys/rsa-key.pem"
)

// BasyxGoStack is a BaSyx Go environment on PostgreSQL plus a dedicated
// replica instance whose schema was migrated by the same BaSyx version.
//
// Unlike the hand-written DDL of the older PostgreSQL integration tests, both
// databases carry BaSyx' real schema: every trigger
// (`*_set_db_updated_at`, `*_sync_administration_timestamps`) and every
// ON DELETE CASCADE foreign key. That is what the replica's generic apply has
// to be validated against — an apply that is correct on trigger-free tables
// can still diverge on BaSyx' own.
type BasyxGoStack struct {
	// Primary holds the host-reachable query and replication DSNs of the
	// database BaSyx writes into (wal_level=logical).
	Primary PostgresConnStrings
	// ReplicaURI is the host-reachable DSN of the replica database on its own
	// PostgreSQL instance. The configuration service has migrated it; it holds
	// BaSyx' system tables and empty entity tables.
	ReplicaURI string
	// BasyxURL is the host base URL of the AAS environment (API at the root).
	BasyxURL string
	// API drives the AAS environment.
	API *BasyxGoAPI

	// Version is the BaSyx Go release of every container in the stack.
	Version string

	nw     *testcontainers.DockerNetwork
	keyPEM []byte
}

// NewReplicaDatabase creates another database on the replica instance,
// migrates it with the configuration service and returns its host DSN. Two
// processes against one primary (adapter and bridge side by side) need one
// replica database each, since a replica stands at one WAL position.
func (st BasyxGoStack) NewReplicaDatabase(ctx context.Context, t *testing.T, name string) string {
	t.Helper()
	admin, err := pgxpool.New(ctx, st.ReplicaURI)
	if err != nil {
		t.Fatalf("itest: replica admin pool: %v", err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, `CREATE DATABASE `+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("itest: create replica database %s: %v", name, err)
	}
	env := basyxGoPGEnv(basyxGoReplicaAlias)
	env["POSTGRES_DBNAME"] = name
	runBasyxGoConfigServiceEnv(ctx, t, st.nw, st.Version, env, st.keyPEM)
	u, err := url.Parse(st.ReplicaURI)
	if err != nil {
		t.Fatalf("itest: parse replica URI: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}

// StartBasyxGoStack boots, on one Docker network and in strict order:
//
//  1. the primary PostgreSQL 16 (wal_level=logical) and the replica
//     PostgreSQL 16, each as its own instance;
//  2. basyxconfigurationservice-go against each, run to completion;
//  3. aasenvironment-go against the primary, waited on until GET /shells
//     answers 200.
//
// The strict order matters: the AAS environment refuses to start on an
// unmigrated database, and a replication slot created before the migration
// would stream the DDL-time rows of BaSyx' system tables.
//
// The registry and discovery integrations are off and no preconfig path is
// set, so the environment writes nothing at startup; the primary's entity
// tables stay empty until the test writes through API.
//
// Everything is torn down via t.Cleanup.
func StartBasyxGoStack(ctx context.Context, t *testing.T) BasyxGoStack {
	t.Helper()
	return StartBasyxGoStackWith(ctx, t, nil)
}

// StartBasyxGoStackWith is StartBasyxGoStack with server settings of the
// primary overridden, e.g. max_slot_wal_keep_size to provoke an invalidated
// slot. They are startup flags (-c): a command-line setting outranks
// ALTER SYSTEM, so a test cannot change them later.
func StartBasyxGoStackWith(ctx context.Context, t *testing.T, primarySettings map[string]string) BasyxGoStack {
	t.Helper()
	return startBasyxGoStack(ctx, t, BasyxGoVersion, primarySettings)
}

// StartBasyxGoStackVersion is StartBasyxGoStack on another BaSyx Go release,
// for the few tests that cover a schema the adapter still supports besides
// the pinned one (cdc.SupportedSchemaVersions).
func StartBasyxGoStackVersion(ctx context.Context, t *testing.T, version string) BasyxGoStack {
	t.Helper()
	return startBasyxGoStack(ctx, t, version, nil)
}

func startBasyxGoStack(ctx context.Context, t *testing.T, version string, primarySettings map[string]string) BasyxGoStack {
	t.Helper()

	nw := StartNetwork(ctx, t)
	keyPEM := devRSAKeyPEM(t)

	primaryURI := startBasyxGoPostgres(ctx, t, nw, basyxGoPrimaryAlias, true, primarySettings)
	replicaURI := startBasyxGoPostgres(ctx, t, nw, basyxGoReplicaAlias, false, nil)

	runBasyxGoConfigService(ctx, t, nw, version, basyxGoPrimaryAlias, keyPEM)
	runBasyxGoConfigService(ctx, t, nw, version, basyxGoReplicaAlias, keyPEM)

	baseURL := startBasyxGoEnvironment(ctx, t, nw, version, keyPEM)

	return BasyxGoStack{
		Primary: PostgresConnStrings{
			QueryURI: primaryURI,
			ReplURI:  primaryURI + "&replication=database",
		},
		ReplicaURI: replicaURI,
		BasyxURL:   baseURL,
		API:        NewBasyxGoAPI(baseURL),
		Version:    version,
		nw:         nw,
		keyPEM:     keyPEM,
	}
}

// StartBasyxGoSchema boots one PostgreSQL 16 on its own network and migrates
// it with the configuration service of BasyxGoVersion, then returns the host
// query DSN of the migrated database. The database carries BaSyx' real schema
// (tables, triggers, foreign keys, nullability) and empty entity tables.
//
// Unlike StartBasyxGoStack there is no replica and no AAS environment, so no
// REST API: it is for tests that write rows directly and read them back
// through the adapter. Such a fixture cannot drift from the schema BaSyx
// deploys, since BaSyx itself created it.
//
// Everything is torn down via t.Cleanup.
func StartBasyxGoSchema(ctx context.Context, t *testing.T) (queryURI string) {
	t.Helper()
	return StartBasyxGoSchemaVersion(ctx, t, BasyxGoVersion)
}

// StartBasyxGoSchemaVersion is StartBasyxGoSchema migrated by the
// configuration service of another BaSyx Go release.
func StartBasyxGoSchemaVersion(ctx context.Context, t *testing.T, version string) (queryURI string) {
	t.Helper()
	nw := StartNetwork(ctx, t)
	uri := startBasyxGoPostgres(ctx, t, nw, basyxGoPrimaryAlias, false, nil)
	runBasyxGoConfigService(ctx, t, nw, version, basyxGoPrimaryAlias, devRSAKeyPEM(t))
	return uri
}

// startBasyxGoPostgres boots one PostgreSQL 16 instance on nw under alias and
// returns its host query DSN for BasyxGoDatabase. logical enables
// wal_level=logical with the shipped stack's replication settings; the
// replica needs none of them. overrides replace or add settings.
func startBasyxGoPostgres(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork, alias string, logical bool, overrides map[string]string) string {
	t.Helper()

	settings := map[string]string{}
	if logical {
		settings["wal_level"] = "logical"
		settings["max_replication_slots"] = "10"
		settings["max_wal_senders"] = "10"
		settings["max_slot_wal_keep_size"] = "2GB"
	}
	for k, v := range overrides {
		settings[k] = v
	}
	cmd := []string{"postgres"}
	keys := make([]string, 0, len(settings))
	for k := range settings {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		cmd = append(cmd, "-c", k+"="+settings[k])
	}

	c, err := testcontainers.Run(ctx, "postgres:16",
		testcontainers.WithExposedPorts("5432/tcp"),
		network.WithNetwork([]string{alias}, nw),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_USER":     basyxGoPGUser,
			"POSTGRES_PASSWORD": basyxGoPGPassword,
			"POSTGRES_DB":       BasyxGoDatabase,
		}),
		testcontainers.WithCmd(cmd...),
		// The second occurrence is the real server: the entrypoint first boots a
		// temporary one for the initdb scripts, logs the same line and shuts it
		// down. Waiting on the first hands back a container whose next
		// connection is refused (the configuration service then exits 1).
		testcontainers.WithWaitStrategy(
			wait.ForAll(
				wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
				wait.ForListeningPort("5432/tcp"),
			).WithDeadline(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("itest: start postgres %s: %v", alias, err)
	}
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate postgres %s: %v", alias, err)
		}
	})

	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("itest: postgres %s host: %v", alias, err)
	}
	port, err := c.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatalf("itest: postgres %s port: %v", alias, err)
	}
	uri := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
		basyxGoPGUser, basyxGoPGPassword, host, port.Port(), BasyxGoDatabase)
	waitForQueryPool(ctx, t, uri)
	return uri
}

// basyxGoPGEnv is the database environment BaSyx Go's services read.
func basyxGoPGEnv(alias string) map[string]string {
	return map[string]string{
		"POSTGRES_HOST":     alias,
		"POSTGRES_PORT":     "5432",
		"POSTGRES_USER":     basyxGoPGUser,
		"POSTGRES_PASSWORD": basyxGoPGPassword,
		"POSTGRES_DBNAME":   BasyxGoDatabase,
	}
}

// runBasyxGoConfigService runs the schema migration against the database at
// alias and fails the test unless it exits 0.
func runBasyxGoConfigService(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork, version, alias string, keyPEM []byte) {
	t.Helper()
	runBasyxGoConfigServiceEnv(ctx, t, nw, version, basyxGoPGEnv(alias), keyPEM)
}

func runBasyxGoConfigServiceEnv(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork, version string, env map[string]string, keyPEM []byte) {
	t.Helper()
	alias := env["POSTGRES_HOST"] + "/" + env["POSTGRES_DBNAME"]

	c, err := testcontainers.Run(ctx,
		"eclipsebasyx/basyxconfigurationservice-go:"+version,
		network.WithNetwork(nil, nw),
		testcontainers.WithEnv(env),
		testcontainers.WithFiles(keyFile(keyPEM)),
		testcontainers.WithWaitStrategy(wait.ForExit().WithExitTimeout(120*time.Second)),
	)
	if err != nil {
		t.Fatalf("itest: run basyx config service on %s: %v", alias, err)
	}
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate basyx config service (%s): %v", alias, err)
		}
	})
	state, err := c.State(ctx)
	if err != nil {
		t.Fatalf("itest: basyx config service (%s) state: %v", alias, err)
	}
	if state.ExitCode != 0 {
		logs, _ := c.Logs(ctx)
		b, _ := io.ReadAll(logs)
		t.Fatalf("itest: basyx config service on %s exited %d\nlogs: %s", alias, state.ExitCode, b)
	}
}

// startBasyxGoEnvironment boots aasenvironment-go against the primary and
// returns its host base URL.
func startBasyxGoEnvironment(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork, version string, keyPEM []byte) string {
	t.Helper()

	env := basyxGoPGEnv(basyxGoPrimaryAlias)
	for k, v := range map[string]string{
		"SERVER_PORT":                         "8082",
		"JWS_PRIVATEKEYPATH":                  basyxGoKeyPath,
		"ABAC_ENABLED":                        "false",
		"GENERAL_AASREGISTRYINTEGRATION":      "false",
		"GENERAL_SUBMODELREGISTRYINTEGRATION": "false",
		"GENERAL_DISCOVERYINTEGRATION":        "false",
	} {
		env[k] = v
	}

	c, err := testcontainers.Run(ctx,
		"eclipsebasyx/aasenvironment-go:"+version,
		testcontainers.WithExposedPorts(basyxGoEnvPort),
		network.WithNetwork(nil, nw),
		testcontainers.WithCmd("/app/aasenvironmentservice"),
		testcontainers.WithEnv(env),
		testcontainers.WithFiles(keyFile(keyPEM)),
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/shells").
				WithPort(basyxGoEnvPort).
				WithStatusCodeMatcher(func(s int) bool { return s == http.StatusOK }).
				WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("itest: start aasenvironment-go: %v", err)
	}
	t.Cleanup(func() {
		if err := c.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate aasenvironment-go: %v", err)
		}
	})
	host, err := c.Host(ctx)
	if err != nil {
		t.Fatalf("itest: aasenvironment-go host: %v", err)
	}
	port, err := c.MappedPort(ctx, basyxGoEnvPort)
	if err != nil {
		t.Fatalf("itest: aasenvironment-go port: %v", err)
	}
	return fmt.Sprintf("http://%s:%s", host, port.Port())
}

// devRSAKeyPEM returns a fresh 2048-bit PKCS#1 RSA key, PEM-wrapped, as
// aasenvironment-go's JWS_PRIVATEKEYPATH expects. Test-only; ABAC is off, so
// the key never authorizes anything. Generated in-process and injected as a
// 0644 file rather than through a keygen container and a shared volume, so
// the distroless nonroot uid can read it without bind-mount permission games.
func devRSAKeyPEM(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("itest: generate RSA key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

func keyFile(keyPEM []byte) testcontainers.ContainerFile {
	return testcontainers.ContainerFile{
		Reader:            bytes.NewReader(keyPEM),
		ContainerFilePath: basyxGoKeyPath,
		FileMode:          0o644,
	}
}
