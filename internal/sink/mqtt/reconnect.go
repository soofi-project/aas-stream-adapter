package mqtt

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// Both Paho clients of this package (publisher and checkpoint store) run with
// AutoReconnect off and reconnect through a reconnector instead.
//
// Why not Paho's AutoReconnect: on a reconnect Paho re-sends an unacknowledged
// QoS-1 message from its store and hands the message ID to a new token.
// claimID completes the old token without an error, so a caller waiting on it
// sees success before the broker has acknowledged anything. If the process
// ends while the message sits only in Paho's in-memory store, the event is lost
// and the checkpoint is already past it.
//
// With AutoReconnect off, a lost connection completes every waiting token with
// "connection lost before Publish completed" (messageIds.cleanUp), and Paho
// never re-sends on its own: Connect with CleanSession=true resets the store.
// A token therefore completes without an error only on its own PUBACK. The
// message ID counter is not reset by cleanUp, so a re-sent message gets a fresh
// ID and its token cannot be completed by an acknowledgement meant for another.
// A race between the old connection's cleanUp and a new Connect can only fail
// a token of the new connection, which ends as error, retry and at worst a
// duplicate, never as success without a PUBACK.

// connector is the subset of paho.Client the reconnect path needs.
type connector interface {
	IsConnectionOpen() bool
	Connect() paho.Token
}

// defaultRetryBackoff is the wait before each retry of a publish. Four attempts
// span about 2.6 s. The first wait also covers Paho's teardown after a loss:
// a Connect in that window is refused ("status can only transition to
// connecting from disconnected"), measured against Mosquitto 2.0.18.
var defaultRetryBackoff = []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second}

// errClosed is returned once Close has run: a publish still retrying during
// shutdown must not open a new connection behind Close's back.
var errClosed = errors.New("mqtt: client closed")

// reconnector re-opens one Paho client after a connection loss and retries a
// publish on it. All reconnects of the client are serialised: the bridge's
// pipelines share one publisher, and a loss fails all their waiting tokens at
// once. The first goroutine reconnects, the others find the connection open
// and only re-send.
type reconnector struct {
	conn    connector
	backoff []time.Duration
	log     *slog.Logger
	name    string // log prefix, e.g. "mqtt" or "mqtt checkpoint"

	mu     sync.Mutex
	closed bool
}

func newReconnector(conn connector, name string, log *slog.Logger) *reconnector {
	return &reconnector{conn: conn, backoff: defaultRetryBackoff, log: log, name: name}
}

// ensure returns nil once the client's connection is open, reconnecting it if
// needed.
func (r *reconnector) ensure(ctx context.Context) error {
	if r.conn.IsConnectionOpen() {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errClosed
	}
	// Re-check under the lock: another goroutine may have reconnected while
	// this one waited.
	if r.conn.IsConnectionOpen() {
		return nil
	}
	r.log.Warn(r.name + ": connection lost, reconnecting")
	tok := r.conn.Connect()
	select {
	case <-tok.Done():
		if err := tok.Error(); err != nil {
			return fmt.Errorf("reconnect: %w", err)
		}
		r.log.Info(r.name + ": reconnected")
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// publish runs send on an open connection and waits for its token, up to
// 1+len(backoff) attempts. It returns nil only when a token completed without
// an error, which with AutoReconnect off means the broker acknowledged at the
// requested QoS. Any other outcome is retried on a reconnected client; the
// last error is returned when the attempts are used up. ctx aborts every wait.
func (r *reconnector) publish(ctx context.Context, send func() paho.Token) error {
	var last error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if attempt > len(r.backoff) {
				return last
			}
			r.log.Warn(r.name+": publish failed, retrying", "attempt", attempt+1, "error", last)
			select {
			case <-time.After(r.backoff[attempt-1]):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := r.ensure(ctx); err != nil {
			if ctx.Err() != nil || errors.Is(err, errClosed) {
				return err
			}
			last = err
			continue
		}
		tok := send()
		select {
		case <-tok.Done():
			if err := tok.Error(); err != nil {
				last = err
				continue
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// close marks the reconnector closed and runs disconnect under its lock, so no
// reconnect can follow the disconnect.
func (r *reconnector) close(disconnect func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if disconnect != nil {
		disconnect()
	}
}
