package ordering

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// natsRecorder subscribes to one subject and records arrival order.
//
// The adapter's NATS sink publishes through JetStream (it waits for the
// stream's ack), and a JetStream publish is an ordinary message on the
// subject, so a core subscription sees every publish that reached the server.
// It records what was delivered to a live subscriber. A publish the adapter
// retries after a lost ack is a duplicate here and in the stream alike, since
// the sink sets no Nats-Msg-Id. A core
// subscription keeps the recorder symmetric with the MQTT one and starts at
// the live end, which is what Recorder.Start promises.
//
// A core subscription is at-most-once: the server disconnects a slow
// consumer. That would be indistinguishable from publisher loss, so the
// disconnect handler fails the run. The client's own pending limits are
// lifted, so the client never drops on its own.
//
// Ordering: nats.go calls an asynchronous subscription's handler from one
// goroutine per subscription, in arrival order.
type natsRecorder struct {
	url     string
	subject string

	conn *nats.Conn
	sub  *nats.Subscription

	mu       sync.Mutex
	messages []RecordedMessage
	err      error
}

func newNATSRecorder(url, subject string) *natsRecorder {
	return &natsRecorder{url: url, subject: subject}
}

func (r *natsRecorder) Topic() string { return r.subject }

func (r *natsRecorder) Start(ctx context.Context) error {
	conn, err := nats.Connect(r.url,
		nats.Name(fmt.Sprintf("ordering-%s-%d", r.subject, time.Now().UnixNano())),
		nats.Timeout(connectTimeout(ctx)),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			r.fail(fmt.Errorf("ordering: nats subscription %s: %w", r.subject, err))
		}),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				r.fail(fmt.Errorf("ordering: nats connection to %s lost: %w", r.url, err))
			}
		}),
	)
	if err != nil {
		return fmt.Errorf("ordering: nats connect %s: %w", r.url, err)
	}
	sub, err := conn.Subscribe(r.subject, func(msg *nats.Msg) {
		// Like MQTT, a core message carries no timestamp of its own; the host
		// clock is the one the ground truth is stamped with.
		at := time.Now()
		payload := append([]byte(nil), msg.Data...)
		r.mu.Lock()
		r.messages = append(r.messages, RecordedMessage{Data: payload, At: at})
		r.mu.Unlock()
	})
	if err != nil {
		conn.Close()
		return fmt.Errorf("ordering: nats subscribe %s: %w", r.subject, err)
	}
	if err := sub.SetPendingLimits(-1, -1); err != nil {
		conn.Close()
		return fmt.Errorf("ordering: nats pending limits %s: %w", r.subject, err)
	}
	// Flush makes the server register the subscription before Start returns,
	// so a message published afterwards cannot be missed.
	if err := conn.FlushTimeout(connectTimeout(ctx)); err != nil {
		conn.Close()
		return fmt.Errorf("ordering: nats flush %s: %w", r.subject, err)
	}
	r.conn, r.sub = conn, sub
	return nil
}

func (r *natsRecorder) fail(err error) {
	r.mu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.mu.Unlock()
}

func (r *natsRecorder) Messages() []RecordedMessage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]RecordedMessage(nil), r.messages...)
}

func (r *natsRecorder) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *natsRecorder) Close() error {
	if r.sub != nil {
		_ = r.sub.Unsubscribe()
	}
	if r.conn != nil {
		r.conn.Close()
	}
	return nil
}
