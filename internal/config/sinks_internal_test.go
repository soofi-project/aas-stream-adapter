package config

import "testing"

// Two URLs the client library dials as the same server normalise to the same
// form, and URLs it dials differently do not.
func TestNormaliseSinkURL(t *testing.T) {
	cases := []struct {
		name string
		typ  SinkType
		a, b string
		same bool
	}{
		{"nats default port", SinkNATS, "nats://h", "nats://h:4222", true},
		{"nats missing scheme", SinkNATS, "h:4222", "nats://h:4222", true},
		{"nats case and trailing slash", SinkNATS, "NATS://H:4222/", "nats://h:4222", true},
		{"nats server list order", SinkNATS, "nats://a:4222,nats://b:4222", "nats://b:4222, nats://a", true},
		{"nats ws default port", SinkNATS, "ws://h", "ws://h:80", true},
		{"nats wss default port", SinkNATS, "wss://h", "wss://h:443", true},
		{"nats other port", SinkNATS, "nats://h:4222", "nats://h:4223", false},
		{"nats other user", SinkNATS, "nats://alice:x@h:4222", "nats://bob:x@h:4222", false},
		{"nats user case kept", SinkNATS, "nats://alice@h:4222", "nats://Alice@h:4222", false},
		{"kafka default port", SinkKafka, "k", "k:9092", true},
		{"kafka list order and case", SinkKafka, "K1:9092,k2", "k2:9092, k1:9092", true},
		{"kafka other port", SinkKafka, "k:9092", "k:9093", false},
		{"mqtt missing scheme", SinkMQTT, "h:1883", "tcp://h:1883", true},
		{"mqtt scheme alias", SinkMQTT, "mqtt://h:1883", "tcp://h:1883", true},
		{"mqtt tls aliases", SinkMQTT, "mqtts://h:8883", "ssl://h:8883", true},
		{"mqtt no default port", SinkMQTT, "tcp://h", "tcp://h:1883", false},
		{"mqtt tcp and tls differ", SinkMQTT, "tcp://h:8883", "ssl://h:8883", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			na, nb := normaliseSinkURL(tc.typ, tc.a), normaliseSinkURL(tc.typ, tc.b)
			if (na == nb) != tc.same {
				t.Errorf("normaliseSinkURL(%q) = %q, normaliseSinkURL(%q) = %q, want same = %v", tc.a, na, tc.b, nb, tc.same)
			}
		})
	}
}
