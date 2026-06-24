//go:build integration

// Package itest provides shared testcontainers helpers for the integration
// tests (build tag `integration`). The helpers boot real MongoDB and Kafka
// brokers and tear them down via t.Cleanup, so each test reads as a plain
// sequence of "start broker, exercise pipeline, assert".
//
// These files compile only under `-tags=integration`; the default
// `go test ./...` run stays unit-only and Docker-free.
package itest

import (
	"context"
	"net/url"
	"testing"

	"github.com/testcontainers/testcontainers-go/modules/mongodb"
)

// StartMongo boots a single-node MongoDB replica set and returns a
// directConnection URI to it. A replica set is mandatory: MongoDB change
// streams (coll.Watch, the AAS source's mechanism) are unavailable on a
// standalone mongod.
//
// The container is terminated via t.Cleanup, so callers never manage its
// lifecycle.
func StartMongo(ctx context.Context, t *testing.T) string {
	t.Helper()

	container, err := mongodb.Run(ctx, "mongo:7", mongodb.WithReplicaSet("rs0"))
	if err != nil {
		t.Fatalf("itest: start mongo: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate mongo: %v", err)
		}
	})

	uri, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("itest: mongo connection string: %v", err)
	}

	// The module's connection string carries ?replicaSet=rs0, which makes the
	// driver perform replica-set discovery and learn the member's host as the
	// container's internal IP (rs.initiate uses the container IP). That IP is
	// not routable from the host, so every operation times out. Force a direct
	// connection to the mapped port instead: the driver then talks only to the
	// single seed and skips discovery, while change streams still work because
	// the node really is a replica-set primary.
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
