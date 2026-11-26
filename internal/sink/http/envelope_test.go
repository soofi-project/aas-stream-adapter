package http

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/event"
)

// The HTTP sink posts to one fixed endpoint and has no topic, so the payload
// carries none; the envelope's commit id still reaches the wire.
func TestHTTPPayloadHasNoTopic(t *testing.T) {
	var body []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	p := testPublisher(t, srv.URL, EncodingJSON, 1)
	defer p.Close()

	if err := p.Publish(context.Background(), sampleEvent(), event.Envelope{CommitID: "c1"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	var wire map[string]any
	if err := json.Unmarshal(body, &wire); err != nil {
		t.Fatal(err)
	}
	if _, ok := wire["topic"]; ok {
		t.Errorf("payload carries topic %v, want none for the HTTP sink", wire["topic"])
	}
	if wire["commitId"] != "c1" {
		t.Errorf("commitId = %v, want c1", wire["commitId"])
	}
}
