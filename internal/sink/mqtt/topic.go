package mqtt

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// maxTopicBytes is the longest topic name MQTT can encode (a two-byte length
// prefix).
const maxTopicBytes = 65535

// ValidateTopic reports whether an MQTT broker delivers a publish on topic:
// a non-empty, well-formed UTF-8 topic name of at most 65535 bytes, without
// U+0000, without the wildcards '+' and '#', and not starting with '$', which
// brokers reserve for themselves. A broker drops such a publish while the
// client still reports success, and on a wildcard or U+0000 it closes the
// connection, losing the next message too.
func ValidateTopic(topic string) error {
	switch {
	case topic == "":
		return fmt.Errorf("mqtt: empty topic")
	case len(topic) > maxTopicBytes:
		return fmt.Errorf("mqtt: topic has %d bytes, at most %d are allowed", len(topic), maxTopicBytes)
	case !utf8.ValidString(topic):
		return fmt.Errorf("mqtt: topic %q is not valid UTF-8", topic)
	case strings.ContainsRune(topic, 0):
		return fmt.Errorf("mqtt: topic %q contains U+0000", topic)
	case strings.ContainsAny(topic, "+#"):
		return fmt.Errorf("mqtt: topic %q contains a wildcard ('+' or '#'), which a publish may not", topic)
	case strings.HasPrefix(topic, "$"):
		return fmt.Errorf("mqtt: topic %q starts with '$', which brokers reserve", topic)
	}
	return nil
}

// ValidateTopic implements mirror.TopicValidator.
func (p *Publisher) ValidateTopic(topic string) error { return ValidateTopic(topic) }

var _ mirror.TopicValidator = (*Publisher)(nil)
