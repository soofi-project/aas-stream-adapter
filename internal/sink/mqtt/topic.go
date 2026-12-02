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
// control characters or noncharacters (refusedRune), without the wildcards
// '+' and '#', and not starting with $SYS. A broker drops such a publish while
// the client still reports success, and on some of them it closes the
// connection. MQTT reserves every '$' topic for the server, but only the $SYS
// prefix is known to be refused (verified against Mosquitto, which delivers
// other '$' topics such as $foo/x); brokers that refuse more are not checked
// here.
func ValidateTopic(topic string) error {
	switch {
	case topic == "":
		return fmt.Errorf("mqtt: empty topic")
	case len(topic) > maxTopicBytes:
		return fmt.Errorf("mqtt: topic has %d bytes, at most %d are allowed", len(topic), maxTopicBytes)
	case !utf8.ValidString(topic):
		return fmt.Errorf("mqtt: topic %q is not valid UTF-8", topic)
	case strings.IndexFunc(topic, refusedRune) >= 0:
		return fmt.Errorf("mqtt: topic %q contains a control character or noncharacter", topic)
	case strings.ContainsAny(topic, "+#"):
		return fmt.Errorf("mqtt: topic %q contains a wildcard ('+' or '#'), which a publish may not", topic)
	case strings.HasPrefix(topic, "$SYS"):
		return fmt.Errorf("mqtt: topic %q starts with $SYS, which the broker keeps for itself", topic)
	}
	return nil
}

// refusedRune reports the code points Mosquitto refuses in a topic: the C0
// and C1 control characters (U+0000 to U+001F, U+007F to U+009F, which
// includes tab and newline) and the Unicode noncharacters (U+FDD0 to U+FDEF
// and the last two code points of every plane). MQTT forbids U+0000 and
// discourages the rest.
func refusedRune(r rune) bool {
	return r < 0x20 || (r >= 0x7f && r <= 0x9f) ||
		(r >= 0xfdd0 && r <= 0xfdef) || r&0xfffe == 0xfffe
}

// ValidateTopic implements mirror.TopicValidator.
func (p *Publisher) ValidateTopic(topic string) error { return ValidateTopic(topic) }

var _ mirror.TopicValidator = (*Publisher)(nil)
