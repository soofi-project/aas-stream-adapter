package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// fakeConn implements connector. Connect opens the connection unless
// connectErrs still holds an error for this call.
type fakeConn struct {
	mu          sync.Mutex
	open        bool
	hang        chan struct{} // when set, Connect's token completes only once it is closed
	connects    int
	connectErrs []error
}

func (c *fakeConn) IsConnectionOpen() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.open
}

func (c *fakeConn) Connect() paho.Token {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.connects++
	if c.hang != nil {
		return &fakeToken{done: c.hang}
	}
	if len(c.connectErrs) > 0 {
		err := c.connectErrs[0]
		c.connectErrs = c.connectErrs[1:]
		return errToken(err)
	}
	c.open = true
	return newDoneToken()
}

func (c *fakeConn) setOpen(open bool) {
	c.mu.Lock()
	c.open = open
	c.mu.Unlock()
}

func (c *fakeConn) connectCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connects
}

func errToken(err error) *fakeToken {
	t := &fakeToken{err: err, done: make(chan struct{})}
	close(t.done)
	return t
}

// testReconnector returns a reconnector with millisecond backoff, so retry
// tests run fast; the attempt count equals production's.
func testReconnector(conn connector) *reconnector {
	r := newReconnector(conn, "mqtt test", slog.Default())
	r.backoff = make([]time.Duration, len(defaultRetryBackoff))
	for i := range r.backoff {
		r.backoff[i] = time.Millisecond
	}
	return r
}

// A token that keeps failing is retried a bounded number of times, then the
// last error comes back: a message the broker answers with a disconnect must
// not loop forever, and the caller must not advance its checkpoint.
func TestReconnectorPublishGivesUpAfterBoundedAttempts(t *testing.T) {
	r := testReconnector(&fakeConn{open: true})
	wantErr := errors.New("connection lost before Publish completed")
	sends := 0
	err := r.publish(context.Background(), func() paho.Token {
		sends++
		return errToken(wantErr)
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("publish error = %v, want %v", err, wantErr)
	}
	if want := 1 + len(defaultRetryBackoff); sends != want {
		t.Errorf("sent %d times, want %d", sends, want)
	}
}

// A failed token followed by a successful one is a success: the re-send was
// acknowledged.
func TestReconnectorPublishRetriesUntilAcknowledged(t *testing.T) {
	conn := &fakeConn{open: true}
	r := testReconnector(conn)
	sends := 0
	err := r.publish(context.Background(), func() paho.Token {
		sends++
		if sends == 1 {
			conn.setOpen(false) // the loss that failed the token
			return errToken(errors.New("connection lost before Publish completed"))
		}
		return newDoneToken()
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if sends != 2 {
		t.Errorf("sent %d times, want 2", sends)
	}
	if got := conn.connectCount(); got != 1 {
		t.Errorf("Connect called %d times, want 1", got)
	}
}

// An idle loss: the connection is already closed when publish starts. It
// reconnects first and sends once. A refused Connect (Paho still tearing down
// the old connection) costs one attempt, not the publish.
func TestReconnectorPublishReconnectsBeforeSending(t *testing.T) {
	conn := &fakeConn{connectErrs: []error{errors.New("status can only transition to connecting from disconnected")}}
	r := testReconnector(conn)
	sends := 0
	err := r.publish(context.Background(), func() paho.Token {
		sends++
		return newDoneToken()
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if sends != 1 {
		t.Errorf("sent %d times, want 1", sends)
	}
	if got := conn.connectCount(); got != 2 {
		t.Errorf("Connect called %d times, want 2 (one refused, one accepted)", got)
	}
}

// Concurrent publishers that hit the same loss reconnect once: the others find
// the connection open under the lock and only re-send.
func TestReconnectorReconnectsOncePerLoss(t *testing.T) {
	conn := &fakeConn{}
	r := testReconnector(conn)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- r.publish(context.Background(), func() paho.Token { return newDoneToken() })
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	if got := conn.connectCount(); got != 1 {
		t.Errorf("Connect called %d times, want 1", got)
	}
}

// After close, a retrying publish must not open a new connection.
func TestReconnectorRefusesToReconnectAfterClose(t *testing.T) {
	conn := &fakeConn{}
	r := testReconnector(conn)
	disconnected := false
	r.close(func() { disconnected = true })
	if !disconnected {
		t.Fatal("close did not run disconnect")
	}
	err := r.publish(context.Background(), func() paho.Token { return newDoneToken() })
	if !errors.Is(err, errClosed) {
		t.Fatalf("publish error = %v, want %v", err, errClosed)
	}
	if got := conn.connectCount(); got != 0 {
		t.Errorf("Connect called %d times after close, want 0", got)
	}
}

// ctx cancelled during the backoff ends the publish with the ctx error.
func TestReconnectorPublishHonorsContextDuringBackoff(t *testing.T) {
	r := testReconnector(&fakeConn{open: true})
	r.backoff = []time.Duration{time.Hour}
	ctx, cancel := context.WithCancel(context.Background())
	err := r.publish(ctx, func() paho.Token {
		cancel()
		return errToken(errors.New("lost"))
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publish error = %v, want context.Canceled", err)
	}
}

// While a Connect hangs (a blackholed broker), waiters still see their ctx,
// close does not wait for the Connect, and the hanging attempt is shared, not
// repeated.
func TestReconnectorWaitersStayResponsiveDuringConnect(t *testing.T) {
	conn := &fakeConn{hang: make(chan struct{})}
	defer close(conn.hang)
	r := testReconnector(conn)

	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() { errs <- r.ensure(ctx) }()
	}
	time.Sleep(20 * time.Millisecond)
	cancel()
	for i := 0; i < 3; i++ {
		select {
		case err := <-errs:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("ensure = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ensure did not return on ctx cancellation while Connect hangs")
		}
	}
	if got := conn.connectCount(); got != 1 {
		t.Errorf("Connect called %d times, want 1 shared attempt", got)
	}

	closed := make(chan struct{})
	go func() {
		r.close(nil)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("close blocked behind a hanging Connect")
	}
}
