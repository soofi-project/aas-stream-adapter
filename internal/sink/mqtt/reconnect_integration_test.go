//go:build integration

package mqtt

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// The tests in this file pin the delivery contract of Publish against a real
// broker: a nil error means the broker acknowledged the message. Mosquitto
// 2.0.18 closes the connection of a client that publishes to a wildcard topic,
// and it closes an existing connection when a second client connects with the
// same ClientID. Both give a connection loss without restarting the container.

// recorder subscribes to a topic filter at QoS 1 and records the AAS id of
// every IDTA payload it receives.
type recorder struct {
	mu  sync.Mutex
	ids map[string]int
}

func newRecorder(t *testing.T, url, filter string) *recorder {
	t.Helper()
	r := &recorder{ids: map[string]int{}}
	opts := paho.NewClientOptions().AddBroker(url).
		SetClientID(fmt.Sprintf("itest-rec-%d", time.Now().UnixNano())).
		SetCleanSession(true)
	c := paho.NewClient(opts)
	if tok := c.Connect(); !tok.WaitTimeout(10*time.Second) || tok.Error() != nil {
		t.Fatalf("recorder connect: %v", tok.Error())
	}
	t.Cleanup(func() { c.Disconnect(250) })
	tok := c.Subscribe(filter, 1, func(_ paho.Client, m paho.Message) {
		var p event.IDTAEventPayload
		if err := json.Unmarshal(m.Payload(), &p); err != nil {
			return
		}
		r.mu.Lock()
		r.ids[event.ObservableReferenceID(p.ObservableReference)]++
		r.mu.Unlock()
	})
	if !tok.WaitTimeout(10*time.Second) || tok.Error() != nil {
		t.Fatalf("recorder subscribe: %v", tok.Error())
	}
	return r
}

func (r *recorder) count(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ids[id]
}

// waitFor reports whether id arrived within d.
func (r *recorder) waitFor(id string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if r.count(id) > 0 {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return r.count(id) > 0
}

func aasEvent(id string) *event.AasEvent {
	return &event.AasEvent{
		Type:      event.AasCreated,
		AAS:       aastypes.NewAssetAdministrationShell(id, aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Now().UTC(),
	}
}

var testSemantics = event.ChangeTypeSemantics{
	Created: event.IRIChangeTypeCreated,
	Updated: event.IRIChangeTypeUpdated,
	Deleted: event.IRIChangeTypeDeleted,
}

// countingHandler counts log records whose message ends with suffix.
type countingHandler struct {
	suffix string
	n      atomic.Int64
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	if strings.HasSuffix(r.Message, h.suffix) {
		h.n.Add(1)
	}
	return nil
}
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }

// takeOver connects a second client with clientID, which makes the broker
// close the first client's connection, and disconnects it again.
func takeOver(t *testing.T, url, clientID string) {
	t.Helper()
	// AutoReconnect off: a thief that reconnected after the publisher took
	// the ClientID back would cause a second loss.
	c := paho.NewClient(paho.NewClientOptions().AddBroker(url).SetClientID(clientID).SetCleanSession(true).SetAutoReconnect(false))
	if tok := c.Connect(); !tok.WaitTimeout(10*time.Second) || tok.Error() != nil {
		t.Fatalf("takeover connect: %v", tok.Error())
	}
	c.Disconnect(0)
}

// A publish the broker answers with a disconnect must not report success, and
// no publish after it may report success for a message that never arrives.
// With Paho's AutoReconnect, the waiting token was completed without an error
// when the reconnect re-sent the message.
func TestPublisher_Integration_NoSuccessWithoutAck(t *testing.T) {
	ctx := context.Background()
	url := itest.StartMQTT(ctx, t)
	rec := newRecorder(t, url, "good/#")

	p, err := New(Config{URL: url, Topic: "aas/events", QoS: 1, Semantics: testSemantics})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	// PublishTo bypasses the dispatcher's topic check, as a broker-side
	// disconnect for any other reason would.
	badCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	err = p.PublishTo(badCtx, "plant/#", aasEvent("urn:bad"), event.Envelope{})
	cancel()
	if err == nil {
		t.Error("PublishTo(plant/#) = nil, want an error: the broker closes the connection and never acknowledges")
	}

	for i := 1; i <= 5; i++ {
		id := fmt.Sprintf("urn:good:%d", i)
		pubCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := p.PublishTo(pubCtx, fmt.Sprintf("good/%d", i), aasEvent(id), event.Envelope{})
		cancel()
		if err != nil {
			t.Logf("PublishTo(good/%d) = %v (allowed: an error is never a loss)", i, err)
			continue
		}
		if !rec.waitFor(id, 5*time.Second) {
			t.Errorf("PublishTo(good/%d) = nil, but the message never arrived", i)
		}
	}
}

// An idle connection loss is recovered by the next publish: it reconnects the
// same client, sends, and the message arrives.
func TestPublisher_Integration_IdleLossReconnects(t *testing.T) {
	ctx := context.Background()
	url := itest.StartMQTT(ctx, t)
	rec := newRecorder(t, url, "idle/#")
	reconnects := &countingHandler{suffix: ": reconnected"}

	const clientID = "itest-idle-publisher"
	p, err := New(Config{URL: url, Topic: "idle/events", QoS: 1, ClientID: clientID, Semantics: testSemantics, Logger: slog.New(reconnects)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	for round := 1; round <= 3; round++ {
		takeOver(t, url, clientID)
		deadline := time.Now().Add(5 * time.Second)
		for p.client.IsConnectionOpen() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if p.client.IsConnectionOpen() {
			t.Fatalf("round %d: publisher still connected after takeover", round)
		}

		id := fmt.Sprintf("urn:idle:%d", round)
		pubCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := p.Publish(pubCtx, aasEvent(id), event.Envelope{})
		cancel()
		if err != nil {
			t.Fatalf("round %d: Publish after idle loss: %v", round, err)
		}
		if !rec.waitFor(id, 5*time.Second) {
			t.Fatalf("round %d: Publish = nil, but the message never arrived", round)
		}
		if got := reconnects.n.Load(); got != int64(round) {
			t.Errorf("round %d: %d reconnects, want %d", round, got, round)
		}
	}
}

// Several goroutines publish while the connection is taken over: every nil
// result is delivered, and the loss costs one reconnect, not one per waiting
// publisher.
func TestPublisher_Integration_ConcurrentPublishersShareOneReconnect(t *testing.T) {
	ctx := context.Background()
	url := itest.StartMQTT(ctx, t)
	rec := newRecorder(t, url, "conc/#")
	reconnects := &countingHandler{suffix: ": reconnected"}

	const clientID = "itest-concurrent-publisher"
	p, err := New(Config{URL: url, Topic: "conc/events", QoS: 1, ClientID: clientID, Semantics: testSemantics, Logger: slog.New(reconnects)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()

	const workers, perWorker = 3, 40
	var wg sync.WaitGroup
	var mu sync.Mutex
	var acked []string
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("urn:conc:%d:%d", w, i)
				pubCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
				err := p.PublishTo(pubCtx, fmt.Sprintf("conc/%d", w), aasEvent(id), event.Envelope{})
				cancel()
				if err == nil {
					mu.Lock()
					acked = append(acked, id)
					mu.Unlock()
				}
				time.Sleep(2 * time.Millisecond)
			}
		}(w)
	}
	time.Sleep(30 * time.Millisecond)
	takeOver(t, url, clientID)
	wg.Wait()

	if len(acked) != workers*perWorker {
		t.Errorf("%d of %d publishes succeeded, want all: one loss is within the retry budget", len(acked), workers*perWorker)
	}
	for _, id := range acked {
		if !rec.waitFor(id, 5*time.Second) {
			t.Errorf("%s: Publish = nil, but the message never arrived", id)
		}
	}
	if got := reconnects.n.Load(); got != 1 {
		t.Errorf("%d reconnects for one takeover, want 1", got)
	}
}
