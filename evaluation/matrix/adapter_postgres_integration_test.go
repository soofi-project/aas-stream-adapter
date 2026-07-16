//go:build integration

package matrix

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestAdapterPostgresAASSmoke proves the aas leg of the three-process
// PostgreSQL adapter topology (mirroring docker-compose.adapter.postgres-kafka.yml,
// #137) works end-to-end: one AAS shell created via the real BaSyx Go REST
// API produces exactly one Kafka event. Task #109.
func TestAdapterPostgresAASSmoke(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-aas"
		cpTopic = "matrix-adapter-postgres-aas-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "aas", topic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	shellID := fmt.Sprintf("https://example.com/shell/matrix-aas-smoke-%d", time.Now().UnixNano())
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before smoke completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateShell(map[string]any{
			"modelType": "AssetAdministrationShell",
			"id":        shellID,
			"assetInformation": map[string]any{
				"assetKind": "Instance",
			},
		})
	})

	findKafkaMsgByKey(ctx, t, in.brokers, topic, shellID, 30*time.Second)
	msgs := drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second)
	if n := countKey(msgs, shellID); n != 1 {
		t.Errorf("events with key %s = %d, want exactly 1\nstderr: %s", shellID, n, p.stderrForDiagnostics())
	}
}

// TestAdapterPostgresConceptDescriptionSmoke proves the conceptdescription
// leg of the topology works end-to-end. Task #109.
func TestAdapterPostgresConceptDescriptionSmoke(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t)

	const (
		topic   = "matrix-adapter-postgres-cd"
		cpTopic = "matrix-adapter-postgres-cd-cp"
	)
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startPostgresAdapter(ctx, t, bin, in, "conceptdescription", topic, cpTopic)

	api := NewBasyxAPI(in.basyxURL)

	cdID := fmt.Sprintf("https://example.com/cd/matrix-cd-smoke-%d", time.Now().UnixNano())
	eventually(t, 60*time.Second, func() error {
		if p.hasExited() {
			t.Fatalf("adapter exited before smoke completed\nstderr: %s", p.stderrForDiagnostics())
		}
		return api.CreateConceptDescription(map[string]any{
			"modelType": "ConceptDescription",
			"id":        cdID,
			"idShort":   "MatrixCDSmoke",
		})
	})

	findKafkaMsgByKey(ctx, t, in.brokers, topic, cdID, 30*time.Second)
	msgs := drainKafkaMessages(ctx, in.brokers, topic, 1*time.Second)
	if n := countKey(msgs, cdID); n != 1 {
		t.Errorf("events with key %s = %d, want exactly 1\nstderr: %s", cdID, n, p.stderrForDiagnostics())
	}
}
