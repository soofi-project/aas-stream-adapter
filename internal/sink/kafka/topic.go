package kafka

import (
	"fmt"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// maxTopicLength is the longest topic name Kafka accepts.
const maxTopicLength = 249

// ValidateTopic reports whether Kafka accepts topic as a topic name: 1 to 249
// characters from ASCII alphanumerics, '.', '_' and '-', and neither "." nor
// "..". The broker rejects anything else on create and on produce, so the
// rule is checked here before a publish that could only fail.
func ValidateTopic(topic string) error {
	if topic == "" {
		return fmt.Errorf("kafka: empty topic name")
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
