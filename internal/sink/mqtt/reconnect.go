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

// defaultRetryBackoff is the wait before each retry of a publish: four
// attempts, 2.6 s of waiting between them. A reconnect inside an attempt is
// bounded by the client's ConnectTimeout, so against an unreachable broker the
// budget runs out later; ctx still ends every wait at once. The first wait
// also covers Paho's teardown after a loss:
// a Connect in that window is refused ("status can only transition to
// connecting from disconnected"), measured against Mosquitto 2.0.18.
var defaultRetryBackoff = []time.Duration{100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second}

// errClosed is returned once Close has run: a publish still retrying during
// shutdown must not open a new connection behind Close's back.
var errClosed = errors.New("mqtt: client closed")

// reconnector re-opens one Paho client after a connection loss and retries a
// publish on it. The bridge's pipelines share one publisher, and a loss fails
// all their waiting tokens at once. Goroutines share the Connect in flight:
// the first starts it, the others wait for the same attempt and then only
// re-send. A refused attempt is not kept, so a caller arriving after it may
// start the next one. Nobody holds the lock while a Connect is in flight, so every waiter
// and Close stay responsive.
type reconnector struct {
	conn    connector
	backoff []time.Duration
	log     *slog.Logger
	name    string // log prefix, e.g. "mqtt" or "mqtt checkpoint"

	mu       sync.Mutex
	closed   bool
	inflight *connectAttempt
}

// connectAttempt is one Connect, shared by every goroutine that needs it. err
// is written before done is closed.
type connectAttempt struct {
	done chan struct{}
	err  error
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
	if r.closed {
		r.mu.Unlock()
		return errClosed
	}
	a := r.inflight
	if a == nil {
		// Re-check under the lock: another goroutine may have reconnected
		// since the check above.
		if r.conn.IsConnectionOpen() {
			r.mu.Unlock()
			return nil
		}
		a = &connectAttempt{done: make(chan struct{})}
		r.inflight = a
		r.log.Warn(r.name + ": connection lost, reconnecting")
		tok := r.conn.Connect() // returns at once; the token completes later
		go func() {
			<-tok.Done()
			r.mu.Lock()
			a.err = tok.Error()
			r.inflight = nil
			r.mu.Unlock()
			if a.err == nil {
				r.log.Info(r.name + ": reconnected")
			}
			close(a.done)
		}()
	}
	r.mu.Unlock()
	select {
	case <-a.done:
		if a.err != nil {
			return fmt.Errorf("reconnect: %w", a.err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ensureWithin calls ensure until it succeeds, with the publish backoff
// between attempts, and stops at ctx's end. Used where nothing is re-sent:
// a Connect refused during Paho's teardown must not end the caller.
func (r *reconnector) ensureWithin(ctx context.Context) error {
	var err error
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if attempt > len(r.backoff) {
				return err
			}
			select {
			case <-time.After(r.backoff[attempt-1]):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err = r.ensure(ctx); err == nil || ctx.Err() != nil || errors.Is(err, errClosed) {
			return err
		}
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
// reconnect can start after the disconnect. Paho's Disconnect returns after
// its quiesce time; a Connect still in flight is ended by Paho afterwards, in
// the background.
func (r *reconnector) close(disconnect func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	if disconnect != nil {
		disconnect()
	}
}
