//go:build integration

package main

import "testing"

// TestPipelineDeliversToNATS is a placeholder for the MongoDB→NATS integration
// coverage requested in #49. It stays skipped until the NATS publisher (#20)
// and the NATS JetStream KV checkpoint store (#50) are implemented; at that
// point this test should mirror TestPipelineDeliversInsert against a NATS
// container (itest.StartNATS) instead of Kafka.
func TestPipelineDeliversToNATS(t *testing.T) {
	t.Skip("NATS publisher (#20) and checkpoint store (#50) not yet implemented")
}
