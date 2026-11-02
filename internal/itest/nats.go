//go:build integration

package itest

import (
	"context"
	"strings"
	"testing"
	"time"

	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
)

// StartNATS boots a NATS server with JetStream enabled via testcontainers and
// returns the connection URL (e.g. "nats://localhost:4222"). The container is
// terminated via t.Cleanup.
func StartNATS(ctx context.Context, t *testing.T) string {
	t.Helper()
	return startNATS(ctx, t, "")
}

// StartNATSWithConfig is StartNATS with extra server configuration (nats.conf
// syntax, e.g. "max_payload: 8MB"), which nats-server accepts only as a file.
func StartNATSWithConfig(ctx context.Context, t *testing.T, conf string) string {
	t.Helper()
	return startNATS(ctx, t, conf)
}

func startNATS(ctx context.Context, t *testing.T, conf string) string {
	t.Helper()

	// The tcnats module already starts the server with "-DV -js" (JetStream
	// enabled); do NOT add WithArgument("js", "") on top — it appends a bare
	// empty argument that nats-server rejects with "unrecognized command".
	var opts []testcontainers.ContainerCustomizer
	if conf != "" {
		opts = append(opts, tcnats.WithConfigFile(strings.NewReader(conf)))
	}
	container, err := tcnats.Run(ctx, "nats:2.10", opts...)
	if err != nil {
		t.Fatalf("itest: start nats: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("itest: terminate nats: %v", err)
		}
	})

	url, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("itest: nats connection string: %v", err)
	}
	return url
}

// FindNATSMessage subscribes to subject on url using a push consumer, returns
// the first message payload received within timeout. Fails the test on timeout.
// The subject must belong to a JetStream stream that already exists.
func FindNATSMessage(t *testing.T, url, subject string, timeout time.Duration) []byte {
	t.Helper()

	nc, err := natsclient.Connect(url)
	if err != nil {
		t.Fatalf("itest: nats connect: %v", err)
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("itest: nats jetstream: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Use an ephemeral ordered consumer to read from the beginning of the
	// stream on the given subject without interfering with other consumers.
	cons, err := js.OrderedConsumer(ctx, streamForSubject(subject), jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		t.Fatalf("itest: create ordered consumer on %q: %v", subject, err)
	}

	msg, err := cons.Next(jetstream.FetchMaxWait(timeout))
	if err != nil {
		t.Fatalf("itest: no message on subject %q within %s: %v", subject, timeout, err)
	}
	return msg.Data()
}

// streamForSubject derives the expected stream name from a subject, matching
// the logic in nats.defaultStream so helpers agree with the publisher.
func streamForSubject(subject string) string {
	return strings.ToUpper(strings.NewReplacer(".", "-").Replace(subject))
}
