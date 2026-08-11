//go:build integration

package itest

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// PostgresConnStrings holds the two connection URIs needed by the WAL streamer:
//   - ReplURI carries replication=database and is used for the pgoutput
//     logical-replication connection.
//   - QueryURI is a normal (non-replication) connection used for administrative
//     queries (create table, check slot status, etc.).
type PostgresConnStrings struct {
	ReplURI  string
	QueryURI string
}

// StartPostgres boots a single-node PostgreSQL 16 container with logical
// replication enabled (wal_level=logical) and returns both the replication and
// query connection URIs.
//
// The container is terminated via t.Cleanup, so callers never manage its
// lifecycle.
func StartPostgres(ctx context.Context, t *testing.T) PostgresConnStrings {
	t.Helper()
	return StartPostgresWith(ctx, t, nil)
}

// postgresSettings are the server settings every test container starts with.
// They mirror the shipped stack (deploy/compose/docker-compose.database.postgres.yml)
// so a test never passes against a configuration nobody deploys —
// max_slot_wal_keep_size in particular governs a failure mode, and its value
// here is generous enough that no test reaches it by accident.
func postgresSettings() map[string]string {
	return map[string]string{
		"wal_level":              "logical",
		"max_replication_slots":  "10",
		"max_wal_senders":        "10",
		"max_slot_wal_keep_size": "2GB",
		"listen_addresses":       "*",
	}
}

// StartPostgresWith is StartPostgres with server settings overridden.
//
// Overrides have to be applied at startup rather than with ALTER SYSTEM +
// pg_reload_conf: a setting passed on the command line outranks
// postgresql.auto.conf, so a reload would appear to succeed and change
// nothing.
func StartPostgresWith(ctx context.Context, t *testing.T, overrides map[string]string) PostgresConnStrings {
	t.Helper()

	settings := postgresSettings()
	for k, v := range overrides {
		settings[k] = v
	}
	cmd := []string{"postgres"}
	// Sorted so the container's command line is stable between runs, which
	// keeps testcontainers' image/cmd logging diffable.
	keys := make([]string, 0, len(settings))
	for k := range settings {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		cmd = append(cmd, "-c", fmt.Sprintf("%s=%s", k, settings[k]))
	}

	req := testcontainers.ContainerRequest{
		Image: "postgres:16-alpine",
		Env: map[string]string{
			"POSTGRES_PASSWORD": "postgres",
		},
		Cmd:          cmd,
		ExposedPorts: []string{"5432/tcp"},
		WaitingFor:   wait.ForLog("database system is ready to accept connections"),
	}

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Fatalf("itest: start postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate postgres: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("itest: postgres host: %v", err)
	}
	mappedPort, err := container.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatalf("itest: postgres port: %v", err)
	}

	base := fmt.Sprintf("postgres://postgres:postgres@%s:%s/postgres?sslmode=disable", host, mappedPort.Port())
	conns := PostgresConnStrings{
		QueryURI: base,
		ReplURI:  base + "&replication=database",
	}

	// Poll until the query pool actually connects — the log line can precede
	// the TCP listener by a few seconds in WSL/Rancher environments.
	waitForQueryPool(ctx, t, conns.QueryURI)
	return conns
}

// waitForQueryPool polls pgxpool.New until the pool can Ping the database.
func waitForQueryPool(ctx context.Context, t *testing.T, uri string) {
	t.Helper()
	for i := 0; i < 30; i++ {
		pool, err := pgxpool.New(ctx, uri)
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			time.Sleep(500 * time.Millisecond)
			continue
		}
		pool.Close()
		return
	}
	t.Fatal("itest: postgres never accepted query connections after 15s")
}
