//go:build integration

package matrix

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
)

// TestSinkSmokes covers the sink dimension of the test matrix,
// which the three existing cells deliberately left out: they all
// observe Kafka. One representative scenario — S1 ElementValueChange, whose
// expected outcome is a differential SmeUpdated(Prop1) — is driven through the
// passthrough adapter into NATS, MQTT and HTTP.
//
// Why S1 and why the expectation is imported rather than restated: the story's
// acceptance criterion is that the expected semantics are encoded once. The
// per-sink assertion is exactly adapterMongoExpectations["S1"] — change type
// Updated, element granularity Prop1 — read from that table, so a semantics
// change lands in one place.
//
// The HTTP subtest carries extra weight beyond the transport: the http sink is
// the only one wired to internal/eventing.Run (fire-and-forget, no checkpoint)
// instead of mirror.Run — see cmd/adapter/wiring.go. Before these smokes that whole
// pipeline had no integration coverage at all.
//
// All three subtests share one startInfra (Mongo + BaSyx + an unused Kafka)
// and one Mongo change stream's worth of container load; each starts its own
// adapter process, since the sink half of the config differs. Sharing matters
// on the Rancher/WSL dev setup, where container pressure is the usual cause of
// flakes (the development notes → "Known environment quirks").
func TestSinkSmokes(t *testing.T) {
	ctx := context.Background()

	in := startInfra(ctx, t)
	natsURL := startNATS(ctx, t)
	mqttURL := startMQTT(ctx, t)
	bin := buildAdapter(ctx, t)

	t.Run("NATS", func(t *testing.T) { runNATSSmoke(ctx, t, bin, in, natsURL) })
	t.Run("MQTT", func(t *testing.T) { runMQTTSmoke(ctx, t, bin, in, mqttURL) })
	t.Run("HTTP", func(t *testing.T) { runHTTPSmoke(ctx, t, bin, in) })
}

// ---- per-sink drivers ----

func runNATSSmoke(ctx context.Context, t *testing.T, bin string, in infra, natsURL string) {
	const subject = "smoke-nats-events"

	p := startAdapterSink(ctx, t, bin, in, map[string]string{
		"SINK_TYPE":        "nats",
		"SINK_URL":         natsURL,
		"SINK_TOPIC":       subject,
		"CHECKPOINT_TYPE":  "nats",
		"CHECKPOINT_TOPIC": "smoke-nats-cp",
	})

	api := NewBasyxAPI(in.basyxURL)
	warmupSink(t, api, p, func() error {
		_, err := tryFindNATSMessage(natsURL, subject, time.Second)
		return err
	})

	smID := runS1(t, api, "nats")
	raw, err := findNATSMessageMatching(natsURL, subject, matchesS1(t, smID), 60*time.Second)
	if err != nil {
		t.Fatalf("nats: %v\nstderr: %s", err, p.stderrForDiagnostics())
	}
	assertS1Payload(t, decodePayloadBytes(t, raw), smID)
}

func runMQTTSmoke(ctx context.Context, t *testing.T, bin string, in infra, mqttURL string) {
	const topic = "smoke/mqtt/events"

	// Subscribe BEFORE the adapter starts. MQTT delivers non-retained messages
	// only to clients already subscribed at publish time — there is no replay
	// like JetStream's, so a late subscriber misses everything published in the
	// meantime, including the event under test.
	msgs, dropped, stopSub := subscribeMQTTAll(t, mqttURL, topic, 256)
	defer stopSub()

	p := startAdapterSink(ctx, t, bin, in, map[string]string{
		"SINK_TYPE":        "mqtt",
		"SINK_URL":         mqttURL,
		"SINK_TOPIC":       topic,
		"CHECKPOINT_TYPE":  "mqtt",
		"CHECKPOINT_TOPIC": "smoke/mqtt/cp",
	})

	api := NewBasyxAPI(in.basyxURL)
	warmupSink(t, api, p, func() error {
		select {
		case <-msgs:
			return nil
		case <-time.After(time.Second):
			return fmt.Errorf("no message on %q yet", topic)
		}
	})

	smID := runS1(t, api, "mqtt")
	raw := awaitMatch(t, "mqtt", p, 60*time.Second, matchesS1(t, smID), dropped, func(d time.Duration) ([]byte, bool) {
		select {
		case m := <-msgs:
			return m, true
		case <-time.After(d):
			return nil, false
		}
	})
	assertS1Payload(t, decodePayloadBytes(t, raw), smID)
}

func runHTTPSmoke(ctx context.Context, t *testing.T, bin string, in infra) {
	sink := newHTTPSinkServer(t)

	// No CHECKPOINT_TYPE: the http sink is fire-and-forget and the config layer
	// rejects a set CHECKPOINT_TYPE outright (internal/config/config.go). Its
	// absence is what selects the eventing.Run pipeline in cmd/adapter/wiring.go.
	p := startAdapterSink(ctx, t, bin, in, map[string]string{
		"SINK_TYPE": "http",
		"SINK_URL":  sink.URL(),
	})

	api := NewBasyxAPI(in.basyxURL)
	warmupSink(t, api, p, func() error {
		if sink.count() == 0 {
			return fmt.Errorf("no POST received yet")
		}
		return nil
	})

	// The eventing pipeline logs a distinct startup line; assert it so a future
	// rewiring that silently routes the http sink through mirror.Run is caught
	// here rather than only by the config unit tests.
	if stderr := p.stderrForDiagnostics(); !strings.Contains(stderr, "adapter starting (eventing)") {
		t.Errorf("http: adapter did not report the eventing pipeline at startup\nstderr: %s", stderr)
	}

	smID := runS1(t, api, "http")
	matches := matchesS1(t, smID)
	var found []byte
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited\nstderr: %s", p.stderrForDiagnostics())
		}
		for _, body := range sink.bodies() {
			if matches(body) {
				found = body
				return nil
			}
		}
		return fmt.Errorf("no POSTed body matching S1 for %s among %d", smID, sink.count())
	})
	assertS1Payload(t, decodePayloadBytes(t, found), smID)
}

// ---- shared scenario driving & assertion ----

// s1Expectation reads the S1 row of the Kafka cell's expectation table — the
// single place the passthrough adapter's S1 semantics are written down. It
// fails loudly on a missing row: silently falling back to the zero value would
// make every subtest burn its full scan timeout and then blame the adapter.
func s1Expectation(t *testing.T) adapterExpectation {
	t.Helper()
	exp, ok := adapterMongoExpectations["S1"]
	if !ok {
		t.Fatal("matrix: no adapter expectation for S1 — adapterMongoExpectations is out of sync")
	}
	return exp
}

// runS1 seeds and mutates scenario S1 against a fresh submodel and returns its
// id. Seed/Mutate come from the shared catalogue, so the smokes exercise the
// same change the Kafka cells do.
//
// Unlike the Kafka cell (adapter_mongo_integration_test.go), this does not wait
// for the seed's SmCreated before mutating. There it is a per-scenario liveness
// check inside a long loop; here warmupSink has just proven the change stream
// is live and only one scenario follows, so the wait would buy nothing. The
// cost is diagnostic only: a seed somehow lost would surface as the generic
// scan timeout rather than as "seed never observed".
func runS1(t *testing.T, api *BasyxAPI, sinkTag string) string {
	t.Helper()
	sc := findScenarioByID("S1")
	ids := ScenarioIDs{
		SubmodelID: fmt.Sprintf("https://example.com/sm/smoke-%s-S1-%d", sinkTag, time.Now().UnixNano()),
	}
	if err := sc.Seed(api, ids); err != nil {
		t.Fatalf("%s: S1 seed: %v", sinkTag, err)
	}
	if err := sc.Mutate(api, ids); err != nil {
		t.Fatalf("%s: S1 mutate: %v", sinkTag, err)
	}
	return ids.SubmodelID
}

// matchesS1 builds the predicate that recognises the S1 mutate event for one
// submodel. Unlike Kafka, NATS/MQTT/HTTP publish everything onto a single
// subject/topic/endpoint with no key (internal/sink/nats/publisher.go,
// internal/sink/http/publisher.go), so warmup and seed events are interleaved
// with the event under test and the only way to pick it out is the payload
// content — the submodel id inside the ObservableReference.
func matchesS1(t *testing.T, submodelID string) func([]byte) bool {
	t.Helper()
	exp := s1Expectation(t)
	return func(raw []byte) bool {
		p, ok := tryDecodePayload(raw)
		if !ok {
			return false
		}
		keys := observableKeys(p.Observable)
		if len(keys) != 2 {
			return false
		}
		if keys[0].Type != "Submodel" || keys[0].Value != submodelID {
			return false
		}
		if keys[1].Type != segmentType(exp.elementIDShort) || keys[1].Value != exp.elementIDShort {
			return false
		}
		return strings.HasSuffix(p.ChangeType, "/"+exp.changeType)
	}
}

// assertS1Payload re-checks the matched message against the S1 expectation,
// this time with failing assertions rather than a silent "not it" — so a near
// miss (right element, wrong granularity) reports what was wrong.
func assertS1Payload(t *testing.T, p idtaPayload, submodelID string) {
	t.Helper()
	exp := s1Expectation(t)

	// Logged so a passing run shows WHICH message was matched — the subtests
	// are fast enough that a silent pass is hard to tell from a vacuous one.
	t.Logf("matched: changeType=%s observable=%v", p.ChangeType, observableKeys(p.Observable))

	if !strings.HasSuffix(p.ChangeType, "/"+exp.changeType) {
		t.Errorf("changeType = %q, want suffix /%s", p.ChangeType, exp.changeType)
	}
	keys := observableKeys(p.Observable)
	if len(keys) != 2 {
		t.Fatalf("ObservableReference len = %d, want 2 (Submodel + the element)", len(keys))
	}
	if keys[0].Type != "Submodel" || keys[0].Value != submodelID {
		t.Errorf("ObservableReference[0] = %s:%s, want Submodel:%s", keys[0].Type, keys[0].Value, submodelID)
	}
	if want := segmentType(exp.elementIDShort); keys[1].Type != want || keys[1].Value != exp.elementIDShort {
		t.Errorf("ObservableReference[1] = %s:%s, want %s:%s (concrete key type)",
			keys[1].Type, keys[1].Value, want, exp.elementIDShort)
	}

	body, ok := p.Payload.(map[string]any)
	if !ok {
		t.Fatalf("payload is %T, want map[string]any", p.Payload)
	}
	if idShort, _ := body["idShort"].(string); idShort != exp.elementIDShort {
		t.Errorf("payload idShort = %v, want %s", body["idShort"], exp.elementIDShort)
	}
	if _, leaked := body["submodelElements"]; leaked {
		t.Error("element-granular payload unexpectedly carries submodelElements (whole-submodel fallback?)")
	}
}

// warmupSink drives throwaway submodel creates until arrived() reports a
// message on the sink, proving the live-tailing adapter's change stream is
// open. Same shape as the Kafka cells' warmup: the adapter does not backfill,
// so a submodel created before the stream opens is simply missed. Each attempt
// uses a fresh id so every poll produces a genuine insert.
func warmupSink(t *testing.T, api *BasyxAPI, p *adapterProc, arrived func() error) {
	t.Helper()
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupID := fmt.Sprintf("https://example.com/sm/smoke-warmup-%d", time.Now().UnixNano())
		if err := api.CreateSubmodel(map[string]any{
			"modelType": "Submodel",
			"id":        warmupID,
			"idShort":   "Warmup",
			"submodelElements": []map[string]any{
				{"modelType": "Property", "idShort": "Prop", "valueType": "xs:string", "value": "warmup"},
			},
		}); err != nil {
			return fmt.Errorf("warmup create: %w", err)
		}
		return arrived()
	})
}

// awaitMatch pulls messages via next until one satisfies pred or timeout
// elapses. Used for the streaming (non-replayable) transports, where a
// non-matching message is consumed and gone.
//
// dropped reports how many messages the subscriber discarded on a full buffer.
// It is folded into the timeout message because a dropped S1 event and an S1
// event that was never published look identical from here — without the count,
// a buffer overflow would be misread as an adapter fault.
func awaitMatch(t *testing.T, sinkTag string, p *adapterProc, timeout time.Duration, pred func([]byte) bool, dropped func() int64, next func(time.Duration) ([]byte, bool)) []byte {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		msg, ok := next(min(time.Until(deadline), 2*time.Second))
		if !ok {
			if p.hasExited() {
				t.Fatalf("%s: adapter exited while waiting for the S1 event\nstderr: %s", sinkTag, p.stderrForDiagnostics())
			}
			continue
		}
		if pred(msg) {
			return msg
		}
	}
	t.Fatalf("%s: no message matching S1 within %s (%d message(s) dropped on a full buffer)\nstderr: %s",
		sinkTag, timeout, dropped(), p.stderrForDiagnostics())
	return nil
}

// tryDecodePayload decodes an IDTA payload without failing the test — the
// match predicates run over every message on a shared subject, including ones
// this test has no claim about.
func tryDecodePayload(raw []byte) (idtaPayload, bool) {
	var p idtaPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return idtaPayload{}, false
	}
	return p, true
}

// ---- MQTT subscriber ----

// subscribeMQTTAll connects a paho subscriber at QoS 0 and funnels every
// payload on topic into a buffered channel. Unlike internal/itest's
// SubscribeMQTT (capacity 1, drop-on-full), this buffers deeply: the smoke must
// scan past the warmup burst to find its own event. Overflow is still possible,
// so the returned counter reports how many payloads were dropped — see
// awaitMatch. The returned cleanup unsubscribes and disconnects.
func subscribeMQTTAll(t *testing.T, brokerURL, topic string, buffer int) (<-chan []byte, func() int64, func()) {
	t.Helper()

	opts := paho.NewClientOptions().
		AddBroker(brokerURL).
		SetClientID(fmt.Sprintf("smoke-sub-%d", time.Now().UnixNano()))
	sub := paho.NewClient(opts)
	if tok := sub.Connect(); tok.Wait() && tok.Error() != nil {
		t.Fatalf("matrix: mqtt subscriber connect: %v", tok.Error())
	}

	ch := make(chan []byte, buffer)
	var dropped atomic.Int64
	if tok := sub.Subscribe(topic, 0, func(_ paho.Client, m paho.Message) {
		select {
		case ch <- m.Payload():
		default:
			// Buffer full. Blocking here would stall paho's delivery
			// goroutine, so the payload is dropped and counted instead.
			dropped.Add(1)
		}
	}); tok.Wait() && tok.Error() != nil {
		t.Fatalf("matrix: mqtt subscribe to %q: %v", topic, tok.Error())
	}

	return ch, dropped.Load, func() {
		_ = sub.Unsubscribe(topic)
		sub.Disconnect(250)
	}
}

// ---- HTTP sink endpoint ----

// httpSinkServer is the subscriber endpoint the http sink POSTs to. The
// adapter runs as a host process (not a container), so a plain httptest.Server
// on localhost is directly reachable.
type httpSinkServer struct {
	srv *httptest.Server
	mu  sync.Mutex
	got [][]byte
}

func newHTTPSinkServer(t *testing.T) *httpSinkServer {
	t.Helper()
	s := &httpSinkServer{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		s.mu.Lock()
		s.got = append(s.got, body)
		s.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *httpSinkServer) URL() string { return s.srv.URL }

// bodies returns a snapshot of everything POSTed so far.
func (s *httpSinkServer) bodies() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, len(s.got))
	copy(out, s.got)
	return out
}

func (s *httpSinkServer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.got)
}
