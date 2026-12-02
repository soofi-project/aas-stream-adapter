//go:build integration

package kafka

import (
	"context"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// ValidateTopic agrees with a real broker in both directions: every topic it
// accepts can be created and produced to, every topic it rejects cannot.
func TestValidateTopicAgreesWithBroker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	url := itest.StartKafka(ctx, t)
	p, err := New(Config{URL: url, Topic: "aas-events", MaxAttempts: 2})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	ev := &event.AasEvent{Type: event.AasCreated, AAS: aastypes.NewAssetAdministrationShell("urn:aas:topic", aastypes.NewAssetInformation(aastypes.AssetKindInstance)), Timestamp: time.Now().UTC()}
	for _, c := range kafkaTopicCases {
		cctx, ccancel := context.WithTimeout(ctx, 30*time.Second)
		ensureErr := p.EnsureRoutedTopic(cctx, c.topic)
		pubErr := p.PublishTo(cctx, c.topic, ev, event.Envelope{})
		ccancel()
		brokerOK := ensureErr == nil && pubErr == nil
		if brokerOK != c.ok {
			t.Errorf("topic %.20q (len %d): broker ok=%v (ensure %v, publish %v), table ok=%v",
				c.topic, len(c.topic), brokerOK, ensureErr, pubErr, c.ok)
		}
		if (ValidateTopic(c.topic) == nil) != brokerOK {
			t.Errorf("topic %.20q: ValidateTopic disagrees with the broker (broker ok=%v)", c.topic, brokerOK)
		}
	}
}
