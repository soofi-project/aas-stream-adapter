package mirror

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	aastypes "github.com/FriedJannik/aas-go-sdk/types"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// oversizePublisher refuses every event as too large, like a sink whose broker
// limit is below the event size.
type oversizePublisher struct{ recordingPublisher }

func (p *oversizePublisher) Publish(context.Context, event.Event, string) error {
	return &EventTooLargeError{Sink: "fake", Size: 5000, Limit: 1000, Hint: "FAKE_LIMIT"}
}

func TestRunHaltsOnOversizeEventWithoutAdvancingCheckpoint(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(prev)

	big := &event.AasEvent{
		Type:      event.AasUpdated,
		AAS:       aastypes.NewAssetAdministrationShell("urn:aas:big", aastypes.NewAssetInformation(aastypes.AssetKindInstance)),
		Timestamp: time.Unix(1700000000, 0).UTC(),
	}
	src := &scriptedSource{items: []StreamItem{
		{Event: big, Checkpoint: Checkpoint("cp-1"), CommitID: "16B374D848"},
		{Event: ev("AAS_UPDATED"), Checkpoint: Checkpoint("cp-2")},
	}}
	store := &memStore{}

	err := Run(context.Background(), src, PassthroughRouter{}, &oversizePublisher{}, store, nil)

	if !errors.Is(err, ErrEventTooLarge) {
		t.Fatalf("Run error = %v, want ErrEventTooLarge", err)
	}
	if len(store.stored) != 0 {
		t.Errorf("stored checkpoints = %v, want none: the oversize change must be retried", cpStrings(store.stored))
	}
	for _, want := range []string{"urn:aas:big", string(big.ChangeType()), "16B374D848", "FAKE_LIMIT", "5000", "1000"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	if n := strings.Count(logs.String(), "level=ERROR"); n != 1 {
		t.Errorf("logged %d ERROR lines, want exactly 1:\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "urn:aas:big") {
		t.Errorf("log lacks the entity:\n%s", logs.String())
	}
}

func TestRunLeavesOtherPublishErrorsUnwrapped(t *testing.T) {
	src := &scriptedSource{items: []StreamItem{{Event: ev("AAS_CREATED"), Checkpoint: Checkpoint("cp-1")}}}
	err := Run(context.Background(), src, PassthroughRouter{}, &recordingPublisher{failAt: 1}, &memStore{}, nil)
	if err != errPublish {
		t.Fatalf("Run error = %v, want the publisher's error unchanged", err)
	}
}
