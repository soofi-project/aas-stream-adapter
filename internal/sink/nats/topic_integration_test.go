//go:build integration

package nats

import (
	"context"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// ValidateTopic agrees with a real JetStream server in both directions: every
// subject it accepts gets a stream and an acknowledged publish, every subject
// it rejects does not.
func TestValidateTopicAgreesWithServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	url := itest.StartNATS(ctx, t)
	p, err := New(Config{URL: url, Subject: "aas-events"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	ev := &event.AasEvent{Type: event.AasCreated, AAS: aastypes.NewAssetAdministrationShell("urn:aas:topic", aastypes.NewAssetInformation(aastypes.AssetKindInstance)), Timestamp: time.Now().UTC()}
	for _, c := range natsSubjectCases {
		cctx, ccancel := context.WithTimeout(ctx, 10*time.Second)
		ensureErr := p.EnsureSubjectStream(cctx, c.subject)
		pubErr := p.PublishTo(cctx, c.subject, ev, event.Envelope{})
		ccancel()
		serverOK := ensureErr == nil && pubErr == nil
		if serverOK != c.ok {
			t.Errorf("subject %q: server ok=%v (ensure %v, publish %v), table ok=%v", c.subject, serverOK, ensureErr, pubErr, c.ok)
		}
		if (ValidateTopic(c.subject) == nil) != serverOK {
			t.Errorf("subject %q: ValidateTopic disagrees with the server (server ok=%v)", c.subject, serverOK)
		}
	}
}
