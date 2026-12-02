package kafka

import (
	"fmt"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// maxTopicLength is the longest topic name Kafka accepts.
const maxTopicLength = 249

// internalTopics are the broker's own topics, which clients cannot produce to.
var internalTopics = map[string]bool{"__consumer_offsets": true, "__transaction_state": true}

// ValidateTopic reports whether Kafka accepts topic as a topic name: 1 to 249
// characters from ASCII alphanumerics, '.', '_' and '-', neither "." nor
// "..", and not an internal topic. The broker rejects anything else on create
// and on produce, so the rule is checked here before a publish that could
// only fail.
//
// Not checked: two names that differ only in '.' versus '_' collide, and the
// broker refuses whichever is created second. That depends on the topics the
// broker already holds.
func ValidateTopic(topic string) error {
	if topic == "" {
		return fmt.Errorf("kafka: empty topic name")
	}
	if internalTopics[topic] {
		return fmt.Errorf("kafka: %q is an internal topic", topic)
	}
	if len(topic) > maxTopicLength {
		return fmt.Errorf("kafka: topic name has %d characters, at most %d are allowed", len(topic), maxTopicLength)
	}
	if topic == "." || topic == ".." {
		return fmt.Errorf("kafka: topic name %q is not allowed", topic)
	}
	for _, r := range topic {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-') {
			return fmt.Errorf("kafka: topic name %q contains %q; only ASCII alphanumerics, '.', '_' and '-' are allowed", topic, r)
		}
	}
	return nil
}

// ValidateTopic implements mirror.TopicValidator.
func (p *Publisher) ValidateTopic(topic string) error { return ValidateTopic(topic) }

var _ mirror.TopicValidator = (*Publisher)(nil)
