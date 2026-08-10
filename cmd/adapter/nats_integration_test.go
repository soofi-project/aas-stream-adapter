//go:build integration

package main

import "testing"

// TestPipelineDeliversToNATS is a placeholder for the MongoDB→NATS integration
// coverage. It stays skipped until the NATS publisher
// and the NATS JetStream KV checkpoint store are implemented; at that
// point this test should mirror TestPipelineDeliversInsert against a NATS
// container (itest.StartNATS) instead of Kafka.
func TestPipelineDeliversToNATS(t *testing.T) {
	t.Skip("NATS publisher and checkpoint store not yet implemented")
}
