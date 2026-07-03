//go:build integration

package itest

import (
	"context"
	"fmt"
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

	req := testcontainers.ContainerRequest{
		Image: "postgres:16-alpine",
		Env: map[string]string{
			"POSTGRES_PASSWORD": "postgres",
		},
		Cmd: []string{
			"postgres",
			"-c", "wal_level=logical",
			"-c", "max_replication_slots=10",
			"-c", "max_wal_senders=10",
			"-c", "listen_addresses=*",
		},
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
