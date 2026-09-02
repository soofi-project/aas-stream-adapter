//go:build integration

package matrix

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Persistent-subscription + token-correlation helper for the observed-state
// cache latency benchmark: subscribed once per subject before the first
// measured write, so per-sample latency reads from a background callback's
// arrival timestamp instead of a poll loop's coarse (500ms class) detection
// granularity — needed because a cache-lookup-only cost, or the barrier's
// absence, can be sub-millisecond.

// extractProp1Token pulls the embedded sequence token out of an IDTA event
// payload: for the exact arm (BEE_EXACT observes Prop1 directly) payload IS
// the Property element, so its own "value" is the token; for the ancestor
// arm (BEE_ANCESTOR observes the whole submodel) payload is the submodel,
// so Prop1's value is nested under "submodelElements". Handles both shapes
// with one recursive walk rather than branching on which arm called it.
func extractProp1Token(payload any) (int64, bool) {
	m, ok := payload.(map[string]any)
	if !ok {
		return 0, false
	}
	if idShort, _ := m["idShort"].(string); idShort == "Prop1" {
		if v, ok := m["value"].(string); ok {
			if tok, err := strconv.ParseInt(v, 10, 64); err == nil {
				return tok, true
			}
		}
	}
	if elems, ok := m["submodelElements"].([]any); ok {
		for _, e := range elems {
			if tok, ok := extractProp1Token(e); ok {
				return tok, true
			}
		}
	}
	return 0, false
}

// tokenSubscription records the host-clock arrival time of every message on
// one subject, keyed by the sequence token embedded in the write that
// produced it (see extractProp1Token). Subscribed once via DeliverNewPolicy,
// so it only sees messages published after it was created — the caller must
// have already established the subject's stream and settled any trailing
// registration-barrier traffic first.
type tokenSubscription struct {
	nc        *natsclient.Conn
	consCtx   jetstream.ConsumeContext
	mu        sync.Mutex
	arrival   map[int64]time.Time
	closeOnce sync.Once
}

func startTokenSubscription(url, subject string) (*tokenSubscription, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, err
	}
	lookupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	stream, err := js.StreamNameBySubject(lookupCtx, subject)
	cancel()
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("stream for %q: %w", subject, err)
	}
	cons, err := js.OrderedConsumer(context.Background(), stream, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
		DeliverPolicy:  jetstream.DeliverNewPolicy,
	})
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("ordered consumer on %q: %w", subject, err)
	}

	s := &tokenSubscription{nc: nc, arrival: map[int64]time.Time{}}
	consCtx, err := cons.Consume(func(msg jetstream.Msg) {
		arrivedAt := time.Now()
		var pl idtaPayload
		if err := json.Unmarshal(msg.Data(), &pl); err != nil {
			return
		}
		tok, ok := extractProp1Token(pl.Payload)
		if !ok {
			return
		}
		s.mu.Lock()
		s.arrival[tok] = arrivedAt
		s.mu.Unlock()
	})
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("consume on %q: %w", subject, err)
	}
	s.consCtx = consCtx
	return s, nil
}

// latencyFor blocks until token's arrival has been recorded (or timeout
// elapses) and returns its latency relative to commitAt.
func (s *tokenSubscription) latencyFor(token int64, commitAt time.Time, timeout time.Duration) (time.Duration, bool) {
	deadline := time.Now().Add(timeout)
	for {
		s.mu.Lock()
		arrivedAt, ok := s.arrival[token]
		s.mu.Unlock()
		if ok {
			return arrivedAt.Sub(commitAt), true
		}
		if time.Now().After(deadline) {
			return 0, false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// close is idempotent: callers both close explicitly (precisely when a
// PostgreSQL ABBA block ends, before the next block's subscriptions are
// created) and register it via t.Cleanup as a safety net against a leak on
// an intervening t.Fatalf, so a double call must not double-Drain.
func (s *tokenSubscription) close() {
	s.closeOnce.Do(func() {
		if s.consCtx != nil {
			s.consCtx.Stop()
		}
		s.nc.Drain()
	})
}

// TestTokenSubscription_SanityAgainstBareNATS pins startTokenSubscription's
// core contract — arrival time keyed by the embedded token, messages
// published before subscription creation are NOT seen — against a bare NATS
// stream with hand-built IDTA-shaped payloads, before any bridge process is
// involved.
func TestTokenSubscription_SanityAgainstBareNATS(t *testing.T) {
	ctx := context.Background()
	natsURL := startNATS(ctx, t)
	subject := "token-subscription-sanity"

	publish := func(token int64) {
		nc, err := natsclient.Connect(natsURL)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatalf("jetstream: %v", err)
		}
		if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
			Name:     streamForSubject(subject),
			Subjects: []string{subject},
		}); err != nil && !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			t.Fatalf("create stream: %v", err)
		}
		payload := idtaPayload{Payload: map[string]any{
			"modelType": "Property", "idShort": "Prop1", "value": strconv.FormatInt(token, 10),
		}}
		data, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if _, err := js.Publish(ctx, subject, data); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	// A message published BEFORE the subscription exists must not be seen —
	// this is the property the settle-then-subscribe ordering in the
	// integration cells depends on.
	publish(0)
	time.Sleep(500 * time.Millisecond)

	sub, err := startTokenSubscription(natsURL, subject)
	if err != nil {
		t.Fatalf("startTokenSubscription: %v", err)
	}
	defer sub.close()

	commitAt := time.Now()
	publish(1)

	latency, ok := sub.latencyFor(1, commitAt, 10*time.Second)
	if !ok {
		t.Fatalf("token 1: no arrival recorded within timeout")
	}
	if latency < 0 {
		t.Errorf("token 1: latency = %v, want >= 0", latency)
	}

	if _, ok := sub.latencyFor(0, time.Now(), 1*time.Second); ok {
		t.Errorf("token 0 (published before subscription creation) was seen, want it filtered out by DeliverNewPolicy")
	}
}
