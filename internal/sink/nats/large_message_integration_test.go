//go:build integration

package nats

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// bigAASEvent returns an AAS-created event whose encoded payload is a little
// over size bytes (the bulk is one description text).
func bigAASEvent(size int) *event.AasEvent {
	aas := aastypes.NewAssetAdministrationShell("urn:aas:big:1", aastypes.NewAssetInformation(aastypes.AssetKindInstance))
	aas.SetDescription([]aastypes.ILangStringTextType{
		aastypes.NewLangStringTextType("en", strings.Repeat("x", size)),
	})
	return &event.AasEvent{Type: event.AasCreated, AAS: aas, Timestamp: time.Now().UTC()}
}

func publishBig(t *testing.T, url string) error {
	t.Helper()
	ctx := context.Background()
	p, err := New(Config{
		URL:     url,
		Subject: "large-message",
		Semantics: event.ChangeTypeSemantics{
			Created: event.IRIChangeTypeCreated,
			Updated: event.IRIChangeTypeUpdated,
			Deleted: event.IRIChangeTypeDeleted,
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer p.Close()
	itest.Eventually(t, 15*time.Second, func() error { return p.EnsureStream(ctx) })
	return p.Publish(ctx, bigAASEvent(4<<20), event.Envelope{})
}

// With the shipped example config (deploy/compose/nats.conf) a ~4 MB event is
// accepted; with the server default (1 MB) it fails with the typed error.
func TestPublisher_Integration_LargeMessage(t *testing.T) {
	ctx := context.Background()

	t.Run("example nats.conf accepts ~4 MB", func(t *testing.T) {
		conf, err := os.ReadFile("../../../deploy/compose/nats.conf")
		if err != nil {
			t.Fatal(err)
		}
		url := itest.StartNATSWithConfig(ctx, t, string(conf))
		if err := publishBig(t, url); err != nil {
			t.Fatalf("Publish with example config: %v", err)
		}
	})

	t.Run("default config rejects it with ErrEventTooLarge", func(t *testing.T) {
		url := itest.StartNATS(ctx, t)
		err := publishBig(t, url)
		var tl *mirror.EventTooLargeError
		if !errors.Is(err, mirror.ErrEventTooLarge) || !errors.As(err, &tl) {
			t.Fatalf("Publish error = %v, want mirror.EventTooLargeError", err)
		}
		if tl.Limit != 1<<20 {
			t.Errorf("reported limit = %d, want the server default 1048576", tl.Limit)
		}
	})
}
