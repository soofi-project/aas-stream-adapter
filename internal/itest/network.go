//go:build integration

package itest

import (
	"context"
	"net/url"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mongodb"
	"github.com/testcontainers/testcontainers-go/network"
)

// MongoNetworkAlias is the stable DNS alias the networked MongoDB container is
// reachable under from other containers on the shared network (e.g. BaSyx).
const MongoNetworkAlias = "mongo"

// StartNetwork creates a Docker network shared by containers that must talk to
// each other (e.g. BaSyx → MongoDB), terminated via t.Cleanup.
//
// Multi-container integration tests (#66) need a user-defined network so the
// containers resolve one another by alias; the host-only single-container
// helpers (StartMongo, StartKafka) do not.
func StartNetwork(ctx context.Context, t *testing.T) *testcontainers.DockerNetwork {
	t.Helper()

	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("itest: create network: %v", err)
	}
	t.Cleanup(func() {
		if err := nw.Remove(context.Background()); err != nil {
			t.Logf("itest: remove network: %v", err)
		}
	})
	return nw
}

// InternalMongoURI is the directConnection URI other containers on the shared
// network use to reach the networked MongoDB by alias. It carries no database in
// the path; the database is configured out of band (BaSyx via
// SPRING_DATA_MONGODB_DATABASE), keeping it independent of which client connects.
const InternalMongoURI = "mongodb://" + MongoNetworkAlias + ":27017/?directConnection=true"

// StartMongoNetworked boots a single-node MongoDB replica set attached to nw
// under MongoNetworkAlias and returns a host directConnection URI to the mapped
// port (for the adapter under test, running on the host). Containers on the same
// network reach the node via InternalMongoURI.
//
// A replica set is mandatory for change streams (see StartMongo); directConnection
// is forced so the driver skips replica-set discovery, whose advertised member
// host (the container's internal IP) is unroutable from the host.
//
// The container is terminated via t.Cleanup.
func StartMongoNetworked(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork) (hostURI string) {
	t.Helper()

	container, err := mongodb.Run(ctx, "mongo:7",
		mongodb.WithReplicaSet("rs0"),
		network.WithNetwork([]string{MongoNetworkAlias}, nw),
	)
	if err != nil {
		t.Fatalf("itest: start networked mongo: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate mongo: %v", err)
		}
	})

	raw, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("itest: mongo connection string: %v", err)
	}
	return forceDirectConnection(t, raw)
}

// forceDirectConnection rewrites a replica-set connection string to a single
// directConnection seed (see StartMongo for the rationale).
func forceDirectConnection(t *testing.T, uri string) string {
	t.Helper()

	u, err := url.Parse(uri)
	if err != nil {
		t.Fatalf("itest: parse mongo uri %q: %v", uri, err)
	}
	q := u.Query()
	q.Del("replicaSet")
	q.Set("directConnection", "true")
	u.RawQuery = q.Encode()
	return u.String()
}
