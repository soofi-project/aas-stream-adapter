package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/ready"
)

// Constructor dispatch (sources, publishers, checkpoint stores) is covered in
// internal/wiring, the shared construction layer of both binaries.

// run must surface a failure to build the source as an error (not a panic) so
// the process exits non-zero and Kubernetes restarts it.
func TestRunReturnsBuildSourceError(t *testing.T) {
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourcePostgreSQL, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build source") {
		t.Fatalf("expected build source error, got %v", err)
	}
}

// A sink map is a bridge setting: the adapter refuses it before touching
// anything, so even a marker file already present stays as it is.
func TestRunRejectsSinkMap(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ready")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourcePostgreSQL, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Sinks:      &config.SinksConfig{Path: "sinks.yaml"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
		ReadyFile:  marker,
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "SINKS_FILE") {
		t.Fatalf("run = %v, want a SINKS_FILE error", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Errorf("marker after the refused start: %v, want it untouched", err)
	}
}

// fakeSource is a minimal source that can signal readiness.
type fakeSource struct{ ready.Notifier }

func (*fakeSource) Name() string { return "fake" }
func (*fakeSource) Start(context.Context, mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	return nil, nil
}

// plainSource cannot signal readiness.
type plainSource struct{}

func (plainSource) Name() string { return "plain" }
func (plainSource) Start(context.Context, mirror.Checkpoint) (<-chan mirror.StreamItem, error) {
	return nil, nil
}

func TestRegisterReadyWritesMarkerOnSignal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ready")
	src := &fakeSource{}
	registerReady(src, path, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if ready.Exists(path) {
		t.Fatal("marker must not exist before the source signals")
	}
	src.Signal()
	if !ready.Exists(path) {
		t.Fatal("marker missing after the source signalled")
	}
}

func TestRegisterReadyLeavesMarkerAbsentForSilentSource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ready")
	registerReady(plainSource{}, path, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if ready.Exists(path) {
		t.Fatal("a source that cannot signal must not produce a marker")
	}
}

// run removes a stale marker before building anything, so a previous run's file
// never reports ready.
func TestRunRemovesStaleMarkerAtStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ready")
	if err := ready.Write(path); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourcePostgreSQL, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
		ReadyFile:  path,
	}
	_ = run(context.Background(), cfg, slog.Default()) // fails to build the source
	if ready.Exists(path) {
		t.Fatal("stale marker survived a failed start")
	}
}

// An unwritable marker location must fail the start instead of leaving the
// process running but never ready.
func TestRunFailsWhenMarkerDirectoryIsMissing(t *testing.T) {
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourcePostgreSQL, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
		ReadyFile:  filepath.Join(t.TempDir(), "missing", "ready"),
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "not writable") {
		t.Fatalf("want a not-writable error, got %v", err)
	}
}

// Settings only cmd/bridge reads are reported when set for the adapter.
func TestBridgeOnlySettingsWarn(t *testing.T) {
	env := map[string]string{"ROUTE_INDEX_BARRIER_TIMEOUT": "10", "ROUTE_INDEX_DELETE_BARRIER_TIMEOUT": "  ",
		// Set by the Dockerfile in every image: must not warn.
		"INDEX_CHECKPOINT_PATH": "/data/route-index-checkpoint"}
	cfg := &config.Config{Perspective: config.PerspectiveObservable}
	got := strings.Join(bridgeOnlySettings(cfg, func(k string) string { return env[k] }), "\n")
	if !strings.Contains(got, "EVENT_PERSPECTIVE=observable") || !strings.Contains(got, "ROUTE_INDEX_BARRIER_TIMEOUT") {
		t.Errorf("warnings = %q, want EVENT_PERSPECTIVE and ROUTE_INDEX_BARRIER_TIMEOUT", got)
	}
	if strings.Contains(got, "INDEX_CHECKPOINT_PATH") || strings.Contains(got, "DELETE_BARRIER") {
		t.Errorf("warnings = %q, want none for the image default INDEX_CHECKPOINT_PATH or a blank value", got)
	}
	if w := bridgeOnlySettings(&config.Config{Perspective: config.PerspectiveChange}, func(string) string { return "" }); len(w) != 0 {
		t.Errorf("warnings = %v for a plain adapter config, want none", w)
	}
}
