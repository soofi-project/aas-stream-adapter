package mqtt

import (
	"strings"
	"testing"
)

// mqttTopicCases pairs a topic with whether an MQTT broker delivers a publish
// on it. The integration test checks the same table against Mosquitto.
var mqttTopicCases = []struct {
	topic string
	ok    bool
}{
	{"plant/line1", true},
	{"a//b", true},
	{"/lead", true},
	{"trail/", true},
	{"plant line1", true},
	{"plant/+", false},
	{"plant/#", false},
	{"a\x00b", false},
	{"plant\tline1", false},
	{"a\x01b", false},
	{"a\x7fb", false},
	{"a\u0085b", false},
	{"a\ufffeb", false},
	{"a\ufdd0b", false},
	{"a\u00a0b", true},
	{"$SYS/x", false},
	{"$foo/x", true},
	{"$SYSTEM/x", false},
	{strings.Repeat("x", 65535), true},
	{strings.Repeat("x", 65536), false},
}

func TestValidateTopic(t *testing.T) {
	for _, bad := range []string{"", "\xff"} {
		if err := ValidateTopic(bad); err == nil {
			t.Errorf("ValidateTopic(%q) = nil, want an error", bad)
		}
	}
	for _, c := range mqttTopicCases {
		if err := ValidateTopic(c.topic); (err == nil) != c.ok {
			t.Errorf("ValidateTopic(%.20q) = %v, want ok=%v", c.topic, err, c.ok)
		}
	}
}
