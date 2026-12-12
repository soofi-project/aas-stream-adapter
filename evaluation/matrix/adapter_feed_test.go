//go:build integration

package matrix

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// adapterEvent is one event the passthrough adapter delivered: its key and its
// raw body. On Kafka the key is the record key. NATS, MQTT and HTTP carry no
// key, so there it is derived from the payload (see eventKeyFromPayload).
type adapterEvent struct {
	key  string
	body []byte
}

// adapterFeed is the consumer side of a passthrough matrix cell: every event
// delivered so far, in arrival order. It is the only part of a cell that
// depends on the sink transport. The expectation tables stay one per backend,
// shared by every transport, because the event is derived before the sink.
type adapterFeed interface {
	events() ([]adapterEvent, error)
}

// eventKeyFromPayload derives the key the adapter gives an event on Kafka from
// the event's observableReference: the submodel id, then "/" and the element
// idShort for an element-granular event. The Kafka cells check that this
// derivation agrees with the record key (runAdapterScenario), which is what
// lets the keyless transports reuse the Kafka cells' assertions unchanged.
func eventKeyFromPayload(raw []byte) (string, error) {
	p, ok := tryDecodePayload(raw)
	if !ok {
		return "", fmt.Errorf("body is not an IDTA event payload: %s", raw)
	}
	keys := observableKeys(p.Observable)
	if len(keys) == 0 {
		return "", fmt.Errorf("event without observableReference keys: %s", raw)
	}
	vals := make([]string, len(keys))
	for i, k := range keys {
		vals[i] = k.Value
	}
	return strings.Join(vals, "/"), nil
}

// keyedFromBodies turns keyless bodies into adapterEvents.
func keyedFromBodies(bodies [][]byte) ([]adapterEvent, error) {
	out := make([]adapterEvent, 0, len(bodies))
	for _, b := range bodies {
		k, err := eventKeyFromPayload(b)
		if err != nil {
			return nil, err
		}
		out = append(out, adapterEvent{key: k, body: b})
	}
	return out, nil
}

// kafkaAdapterFeed reads the cell's single-partition event topic from offset 0.
type kafkaAdapterFeed struct {
	ctx     context.Context
	brokers string
	topic   string
}

func (f kafkaAdapterFeed) events() ([]adapterEvent, error) {
	msgs := drainKafkaMessages(f.ctx, f.brokers, f.topic, 1*time.Second)
	out := make([]adapterEvent, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, adapterEvent{key: string(m.Key), body: m.Value})
	}
	return out, nil
}

// natsAdapterFeed replays the JetStream stream behind the event subject.
type natsAdapterFeed struct {
	url     string
	subject string
}

func (f natsAdapterFeed) events() ([]adapterEvent, error) {
	bodies, err := drainNATSSubject(f.url, f.subject)
	if err != nil {
		return nil, err
	}
	return keyedFromBodies(bodies)
}

// mqttAdapterFeed reads one topic of an mqttFeed, which must have subscribed
// before the adapter started (MQTT does not replay).
type mqttAdapterFeed struct {
	feed  *mqttFeed
	topic string
}

func (f mqttAdapterFeed) events() ([]adapterEvent, error) {
	f.feed.mu.Lock()
	bodies := append([][]byte(nil), f.feed.msgs[f.topic]...)
	f.feed.mu.Unlock()
	return keyedFromBodies(bodies)
}

// httpAdapterFeed reads every body POSTed to the test's HTTP sink server.
type httpAdapterFeed struct {
	sink *httpSinkServer
}

func (f httpAdapterFeed) events() ([]adapterEvent, error) {
	return keyedFromBodies(f.sink.bodies())
}

// natsSinkEnv, mqttAdapterSinkEnv and httpSinkEnv are the sink half of the
// adapter's config for the keyless transports.
func natsSinkEnv(url, subject, cpSubject string) map[string]string {
	return map[string]string{
		"SINK_TYPE":        "nats",
		"SINK_URL":         url,
		"SINK_TOPIC":       subject,
		"CHECKPOINT_TYPE":  "nats",
		"CHECKPOINT_TOPIC": cpSubject,
	}
}

func mqttAdapterSinkEnv(url, topic, cpTopic string) map[string]string {
	return map[string]string{
		"SINK_TYPE":        "mqtt",
		"SINK_URL":         url,
		"SINK_TOPIC":       topic,
		"CHECKPOINT_TYPE":  "mqtt",
		"CHECKPOINT_TOPIC": cpTopic,
	}
}

// httpSinkEnv sets no CHECKPOINT_TYPE: the http sink is fire-and-forget, the
// config layer rejects a checkpoint for it, and its absence selects the
// eventing pipeline instead of the mirror pipeline (cmd/adapter/wiring.go).
func httpSinkEnv(url string) map[string]string {
	return map[string]string{"SINK_TYPE": "http", "SINK_URL": url}
}

// countEventKey counts the events that carry key.
func countEventKey(evs []adapterEvent, key string) int {
	n := 0
	for _, e := range evs {
		if e.key == key {
			n++
		}
	}
	return n
}

// countSubmodelEvents counts every event about one submodel: the bare id plus
// its element keys (id + "/" + idShort). The "/" keeps a sibling barrier
// submodel (id + "-barrier-<nanos>") out of the count; see countSubmodelKeys.
func countSubmodelEvents(evs []adapterEvent, submodelID string) int {
	n := 0
	for _, e := range evs {
		if e.key == submodelID || strings.HasPrefix(e.key, submodelID+"/") {
			n++
		}
	}
	return n
}

// awaitEventsByKey polls feed until at least n events carry key and returns
// them in arrival order, failing the test with the adapter's stderr after
// timeout.
func awaitEventsByKey(t *testing.T, p *adapterProc, feed adapterFeed, key string, n int, timeout time.Duration) []adapterEvent {
	t.Helper()
	var matched []adapterEvent
	eventually(t, timeout, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited\nstderr: %s", p.stderrForDiagnostics())
		}
		evs, err := feed.events()
		if err != nil {
			return err
		}
		matched = matched[:0]
		for _, e := range evs {
			if e.key == key {
				matched = append(matched, e)
			}
		}
		if len(matched) < n {
			return fmt.Errorf("only %d event(s) with key %s so far, waiting for %d", len(matched), key, n)
		}
		return nil
	})
	return matched
}

// adapterFeedWarmup creates throwaway submodels until the feed shows an event,
// proving the adapter's change stream or replication slot is live. The
// adapter live-tails, so a write before that point is missed, not delayed.
func adapterFeedWarmup(t *testing.T, api *BasyxAPI, p *adapterProc, feed adapterFeed, cellName string) {
	t.Helper()
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited before warmup completed\nstderr: %s", p.stderrForDiagnostics())
		}
		warmupID := fmt.Sprintf("https://example.com/sm/%s-warmup-%d", cellName, time.Now().UnixNano())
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
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			evs, err := feed.events()
			if err != nil {
				return err
			}
			if len(evs) > 0 {
				return nil
			}
			time.Sleep(200 * time.Millisecond)
		}
		return fmt.Errorf("no event delivered yet")
	})
}

// runAdapterFeedMatrix runs the S1-S9 catalogue against a live passthrough
// adapter behind feed, after a warmup.
func runAdapterFeedMatrix(t *testing.T, api *BasyxAPI, p *adapterProc, feed adapterFeed, idPrefix string, expectations map[string]adapterExpectation) {
	t.Helper()
	adapterFeedWarmup(t, api, p, feed, idPrefix)
	for _, sc := range Scenarios {
		t.Run(sc.ID+"_"+sc.Name, func(t *testing.T) {
			runAdapterScenario(t, api, p, feed, idPrefix, expectations, sc)
		})
	}
}
