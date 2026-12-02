//go:build integration

package mqtt

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"
	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// ValidateTopic agrees with Mosquitto in both directions: a publish on every
// topic it accepts reaches a subscriber, a publish on every topic it rejects
// does not. The client reports success either way, so delivery is the only
// verdict. Each case uses its own publisher, because a rejected publish can
// cost the connection.
func TestValidateTopicAgreesWithBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	url := itest.StartMQTT(ctx, t)

	var mu sync.Mutex
	got := map[string]int{}
	sub := paho.NewClient(paho.NewClientOptions().AddBroker(url).SetClientID("topic-check-sub"))
	// The container reports ready before Mosquitto accepts connections.
	itest.Eventually(t, 30*time.Second, func() error {
		tok := sub.Connect()
		tok.Wait()
		return tok.Error()
	})
	defer sub.Disconnect(250)
	record := func(_ paho.Client, m paho.Message) { mu.Lock(); got[m.Topic()]++; mu.Unlock() }
	// '#' does not match topics starting with '$'.
	for _, f := range []string{"#", "$SYS/#", "$foo/#", "$SYSTEM/#"} {
		if tok := sub.Subscribe(f, 1, record); tok.Wait() && tok.Error() != nil {
			t.Fatalf("subscribe %s: %v", f, tok.Error())
		}
	}

	ev := &event.AasEvent{Type: event.AasCreated, AAS: aastypes.NewAssetAdministrationShell("urn:aas:topic", aastypes.NewAssetInformation(aastypes.AssetKindInstance)), Timestamp: time.Now().UTC()}
	for i, c := range mqttTopicCases {
		p, err := New(Config{URL: url, Topic: "aas-events", QoS: 1, ClientID: fmt.Sprintf("topic-check-%d", i)})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
		_ = p.PublishTo(cctx, c.topic, ev, event.Envelope{})
		ccancel()
		delivered := false
		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			mu.Lock()
			delivered = got[c.topic] > 0
			mu.Unlock()
			if delivered {
				break
			}
		}
		_ = p.Close()
		if delivered != c.ok {
			t.Errorf("topic %.20q (len %d): delivered=%v, table ok=%v", c.topic, len(c.topic), delivered, c.ok)
		}
		if (ValidateTopic(c.topic) == nil) != delivered {
			t.Errorf("topic %.20q: ValidateTopic disagrees with the broker (delivered=%v)", c.topic, delivered)
		}
	}
}
