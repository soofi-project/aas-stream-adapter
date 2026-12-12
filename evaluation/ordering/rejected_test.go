package ordering

import (
	"os"
	"strings"
	"testing"
)

// TestCountRejectedPublishesOnBasyxLog counts the swallowed publish failures in
// an excerpt of BaSyx Java's log from an N=50 MQTT sweep (2.0.0-milestone-10,
// Paho 1.2.5): 407 of 500 events arrived, and the log holds 93 failures, each
// an ERROR line followed by a "Too many publishes in progress" stack trace.
// The stack trace lines must not count, only the logged line.
func TestCountRejectedPublishesOnBasyxLog(t *testing.T) {
	log, err := os.ReadFile("testdata/basyx-mqtt-rejected.log")
	if err != nil {
		t.Fatal(err)
	}
	if got := CountRejectedPublishes(log); got != 93 {
		t.Fatalf("CountRejectedPublishes = %d, want 93", got)
	}
	if got := strings.Count(string(log), "Too many publishes in progress"); got != 93 {
		t.Fatalf("excerpt holds %d in-flight rejections, want 93 (testdata changed?)", got)
	}
}

func TestCountRejectedPublishesIgnoresOtherLines(t *testing.T) {
	log := []byte("2026-12-03T12:51:30Z  INFO 1 --- Tomcat initialized with port 8081\n" +
		"org.eclipse.paho.client.mqttv3.MqttException: Too many publishes in progress\n")
	if got := CountRejectedPublishes(log); got != 0 {
		t.Fatalf("CountRejectedPublishes = %d, want 0", got)
	}
}

// TestCountRejectedPublishesOnMilestone17Wording covers the line
// MqttEventPublisher logs since milestone-14. Its stack trace repeats neither
// spelling, so each failure still counts once.
func TestCountRejectedPublishesOnMilestone17Wording(t *testing.T) {
	log := []byte("2026-12-12T00:10:00.000Z ERROR 1 --- [AAS Environment] [nio-8081-exec-3] o.e.d.b.s.f.mqtt.MqttSubmodelRepository : " +
		"Could not send MQTT message to topic 'sm-repository/sm-repo/submodels/dXJuOmE_YWE/submodelElements/P/value/updated'\n" +
		"org.eclipse.paho.client.mqttv3.MqttException: Too many publishes in progress\n" +
		"\tat org.eclipse.paho.client.mqttv3.internal.ClientState.send(ClientState.java:514)\n" +
		"2026-12-12T00:10:00.001Z ERROR 1 --- [AAS Environment] [nio-8081-exec-4] o.e.d.b.s.f.mqtt.MqttSubmodelRepository : " +
		"Could not send MQTT message to topic 'sm-repository/sm-repo/submodels/dXJuOmE_YWE/submodelElements/P/value/updated'\n")
	if got := CountRejectedPublishes(log); got != 2 {
		t.Fatalf("CountRejectedPublishes = %d, want 2", got)
	}
}

// TestRejectCounterAdvance checks the per-cell attribution: each call yields
// the increase since the previous one, and a shrinking total (rotated log)
// restarts the count instead of going negative.
func TestRejectCounterAdvance(t *testing.T) {
	c := NewRejectCounter("unused")
	for i, step := range []struct{ total, want int }{
		{5, 5},   // drained before the gate
		{5, 0},   // gate: nothing new
		{98, 93}, // N=50 cell
		{3, 3},   // log rotated without a restart
	} {
		if got := c.advance(step.total); got != step.want {
			t.Fatalf("step %d: advance(%d) = %d, want %d", i, step.total, got, step.want)
		}
	}
}

func TestRejectConsistent(t *testing.T) {
	if !rejectConsistent(500, 407, 93) {
		t.Fatal("500 commits = 407 events + 93 rejected should be consistent")
	}
	if rejectConsistent(500, 400, 93) {
		t.Fatal("7 messages unaccounted for should be inconsistent")
	}
}
