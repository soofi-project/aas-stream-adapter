//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The passthrough adapter's S1-S9 matrix over the transports other than
// Kafka. Each cell reuses its backend's expectation table unchanged
// (adapterMongoExpectations / adapterPostgresExpectations): the event is
// derived before the sink, so a transport may change how an event travels
// but never which event it is. Only the feed differs (adapter_feed_test.go).
//
// The HTTP cells carry the most weight. The http sink has no checkpoint store
// and runs the eventing pipeline (internal/eventing), not the mirror pipeline
// the broker sinks run, so these cells are the only matrix evidence for that
// second path.

// ---- MongoDB (BaSyx Java) ----

func TestAdapterMongoMatrixNATS(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)
	const subject = "matrix-adapter-mongo-nats"
	p := startAdapterSink(ctx, t, buildAdapter(ctx, t), in, natsSinkEnv(natsURL, subject, subject+"-cp"))
	runAdapterFeedMatrix(t, NewBasyxAPI(in.basyxURL), p, natsAdapterFeed{url: natsURL, subject: subject},
		"matrix-mongo-nats", adapterMongoExpectations)
}

func TestAdapterMongoMatrixMQTT(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	broker := startMQTT(ctx, t)
	feed := startMQTTFeed(t, broker)
	const topic = "matrix/adapter-mongo-mqtt"
	p := startAdapterSink(ctx, t, buildAdapter(ctx, t), in, mqttAdapterSinkEnv(broker, topic, topic+"-cp"))
	runAdapterFeedMatrix(t, NewBasyxAPI(in.basyxURL), p, mqttAdapterFeed{feed: feed, topic: topic},
		"matrix-mongo-mqtt", adapterMongoExpectations)
}

func TestAdapterMongoMatrixHTTP(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	sink := newHTTPSinkServer(t)
	p := startAdapterSink(ctx, t, buildAdapter(ctx, t), in, httpSinkEnv(sink.URL()))
	assertEventingPipeline(t, p)
	runAdapterFeedMatrix(t, NewBasyxAPI(in.basyxURL), p, httpAdapterFeed{sink: sink},
		"matrix-mongo-http", adapterMongoExpectations)
	assertNoDroppedEvents(t, p)
}

// ---- PostgreSQL (BaSyx Go) ----
//
// These cells run on the Kafka-free startPostgresStack: nothing in them
// touches Kafka.

func TestAdapterPostgresMatrixNATS(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	natsURL := startNATS(ctx, t)
	const subject = "matrix-adapter-pg-nats"
	p := startPostgresAdapterSink(ctx, t, buildAdapter(ctx, t), stack.postgresHostURI, stack.replicaHostURI,
		"submodel", natsSinkEnv(natsURL, subject, subject+"-cp"))
	runAdapterFeedMatrix(t, NewBasyxAPI(stack.basyxURL), p, natsAdapterFeed{url: natsURL, subject: subject},
		"matrix-pg-nats", adapterPostgresExpectations)
}

func TestAdapterPostgresMatrixMQTT(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	broker := startMQTT(ctx, t)
	feed := startMQTTFeed(t, broker)
	const topic = "matrix/adapter-pg-mqtt"
	p := startPostgresAdapterSink(ctx, t, buildAdapter(ctx, t), stack.postgresHostURI, stack.replicaHostURI,
		"submodel", mqttAdapterSinkEnv(broker, topic, topic+"-cp"))
	runAdapterFeedMatrix(t, NewBasyxAPI(stack.basyxURL), p, mqttAdapterFeed{feed: feed, topic: topic},
		"matrix-pg-mqtt", adapterPostgresExpectations)
}

func TestAdapterPostgresMatrixHTTP(t *testing.T) {
	ctx := context.Background()
	stack := startPostgresStack(ctx, t)
	sink := newHTTPSinkServer(t)
	p := startPostgresAdapterSink(ctx, t, buildAdapter(ctx, t), stack.postgresHostURI, stack.replicaHostURI,
		"submodel", httpSinkEnv(sink.URL()))
	assertEventingPipeline(t, p)
	runAdapterFeedMatrix(t, NewBasyxAPI(stack.basyxURL), p, httpAdapterFeed{sink: sink},
		"matrix-pg-http", adapterPostgresExpectations)
	assertNoDroppedEvents(t, p)
}

// assertNoDroppedEvents fails the cell if the eventing runner dropped an event
// after a failed POST. A dropped event would let S7's "no event" pass for the
// wrong reason, since the runner moves on without retrying from a checkpoint.
func assertNoDroppedEvents(t *testing.T, p *adapterProc) {
	t.Helper()
	if stderr := p.stderrSnapshot(); strings.Contains(stderr, "publish failed, dropping event") {
		t.Errorf("eventing runner dropped an event during the cell\nstderr: %s", p.stderrForDiagnostics())
	}
}

// assertEventingPipeline checks that the http sink really runs the eventing
// pipeline, so a rewiring that routes it through the mirror pipeline cannot
// pass these cells as evidence for the eventing path. The startup line is
// logged before the adapter consumes, so it is present once the process has
// reached its startup marker; the MongoDB start has no such barrier, hence
// the short wait.
func assertEventingPipeline(t *testing.T, p *adapterProc) {
	t.Helper()
	eventually(t, 20*time.Second, func() error {
		if strings.Contains(p.stderrSnapshot(), "adapter starting (eventing)") {
			return nil
		}
		return fmt.Errorf("adapter has not logged the eventing pipeline's startup line\nstderr: %s", p.stderrForDiagnostics())
	})
}
