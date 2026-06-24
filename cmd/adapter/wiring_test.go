package main

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
)

// newSource must reject backends that are configured but not yet wired into the
// composition root, with a clear "not yet implemented" message rather than a
// nil panic downstream.
func TestNewSourceUnimplementedBackends(t *testing.T) {
	for _, typ := range []config.SourceType{config.SourceCouchDB, config.SourcePostgreSQL} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := newSource(context.Background(), config.SourceConfig{
				Type:   typ,
				Entity: config.EntityAAS,
				URI:    "irrelevant",
			}, slog.Default())
			if err == nil {
				t.Fatalf("expected error for unimplemented backend %q", typ)
			}
			if !strings.Contains(err.Error(), "not yet implemented") {
				t.Errorf("error %q should mention 'not yet implemented'", err)
			}
		})
	}
}

// newSource for MongoDB must select the adapter matching the configured entity.
// A URI without a database makes every entity adapter's constructor fail in
// ResolveDatabaseName before any network I/O, and the error is prefixed with
// the adapter's package name — which proves the correct adapter was picked.
func TestNewSourceMongoDispatchesPerEntity(t *testing.T) {
	cases := map[config.SourceEntity]string{
		config.EntityAAS:                "mongo/aas",
		config.EntitySubmodel:           "mongo/submodel",
		config.EntityConceptDescription: "mongo/conceptdescription",
	}
	for entity, wantPrefix := range cases {
		t.Run(string(entity), func(t *testing.T) {
			_, err := newSource(context.Background(), config.SourceConfig{
				Type:   config.SourceMongoDB,
				Entity: entity,
				URI:    "mongodb://localhost:27017", // no database in path
			}, slog.Default())
			if err == nil {
				t.Fatalf("expected error for database-less URI")
			}
			if !strings.Contains(err.Error(), wantPrefix) {
				t.Errorf("error %q should originate from the %q adapter", err, wantPrefix)
			}
		})
	}
}

// newPublisher rejects every sink backend until its publisher lands (#20/#21/#22).
func TestNewPublisherUnimplemented(t *testing.T) {
	for _, typ := range []config.SinkType{config.SinkNATS, config.SinkMQTT} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := newPublisher(context.Background(), config.SinkConfig{Type: typ, URL: "x"}, config.EncodingJSON, slog.Default())
			if err == nil || !strings.Contains(err.Error(), "not yet implemented") {
				t.Fatalf("expected 'not yet implemented' error, got %v", err)
			}
		})
	}
}

// The Kafka sink is now wired: newPublisher must construct a real publisher
// (kafka-go connects lazily, so this does no network I/O) rather than the
// not-implemented error path.
func TestNewPublisherKafka(t *testing.T) {
	pub, err := newPublisher(context.Background(), config.SinkConfig{
		Type:  config.SinkKafka,
		URL:   "localhost:9092",
		Topic: "aas-events",
	}, config.EncodingJSON, slog.Default())
	if err != nil {
		t.Fatalf("newPublisher(kafka): %v", err)
	}
	defer pub.Close()
	if !strings.Contains(pub.Name(), "kafka") {
		t.Errorf("Name() = %q, want a kafka publisher", pub.Name())
	}
}

// newCheckpointStore rejects every backend until its store lands (#50/#61).
func TestNewCheckpointStoreUnimplemented(t *testing.T) {
	for _, typ := range []config.SinkType{config.SinkNATS, config.SinkMQTT, config.SinkKafka} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := newCheckpointStore(context.Background(), config.CheckpointConfig{Type: typ}, config.SinkConfig{Type: typ, URL: "x"}, slog.Default())
			if err == nil || !strings.Contains(err.Error(), "not yet implemented") {
				t.Fatalf("expected 'not yet implemented' error, got %v", err)
			}
		})
	}
}

// run must surface a failure to build the source as an error (not a panic) so
// the process exits non-zero and Kubernetes restarts it.
func TestRunReturnsBuildSourceError(t *testing.T) {
	cfg := &config.Config{
		Source:     config.SourceConfig{Type: config.SourceCouchDB, Entity: config.EntityAAS, URI: "x"},
		Sink:       config.SinkConfig{Type: config.SinkKafka, URL: "x"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkKafka},
		Encoding:   config.EncodingJSON,
	}
	err := run(context.Background(), cfg, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "build source") {
		t.Fatalf("expected build source error, got %v", err)
	}
}
