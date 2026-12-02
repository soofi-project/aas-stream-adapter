package kafka

import (
	"strings"
	"testing"
)

// kafkaTopicCases pairs a topic with whether Kafka accepts it. The integration
// test checks the same table against a real broker.
var kafkaTopicCases = []struct {
	topic string
	ok    bool
}{
	{"plant.line1", true},
	{"Plant_line-1", true},
	{strings.Repeat("x", 249), true},
	{strings.Repeat("x", 250), false},
	{"plant/line1", false},
	{"plant line1", false},
	{"ünicode", false},
	{".", false},
	{"..", false},
	{"...", true},
	{"__consumer_offsets", false},
	{"__transaction_state", false},
	{"__foo", true},
}

func TestValidateTopic(t *testing.T) {
	if err := ValidateTopic(""); err == nil {
		t.Error(`ValidateTopic("") = nil, want an error`)
	}
	for _, c := range kafkaTopicCases {
		if err := ValidateTopic(c.topic); (err == nil) != c.ok {
			t.Errorf("ValidateTopic(%.20q) = %v, want ok=%v", c.topic, err, c.ok)
		}
	}
}
