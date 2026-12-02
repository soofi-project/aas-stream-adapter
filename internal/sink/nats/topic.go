package nats

import (
	"fmt"
	"strings"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// subjectSeparators are the characters nats-server refuses in a subject.
// Other whitespace (vertical tab, U+0085, U+00A0) is accepted.
const subjectSeparators = " \t\r\n\f"

// ValidateTopic reports whether NATS JetStream acknowledges a publish on
// subject: non-empty, without space, tab, CR, LF or FF, without an empty token
// (a leading, trailing or doubled '.'), without the wildcard tokens '*' and
// '>', and outside the server's own $JS. and $SYS. namespaces.
//
// A wildcard subject gets a stream only when it overlaps no existing stream,
// and '>' is invalid anywhere but last, so whether it publishes depends on
// the server's state; it is refused outright. A subject in $JS. or $SYS.
// reaches the server's API instead of a stream.
func ValidateTopic(subject string) error {
	switch {
	case subject == "":
		return fmt.Errorf("nats: empty subject")
	case strings.ContainsAny(subject, subjectSeparators):
		return fmt.Errorf("nats: subject %q contains whitespace", subject)
	case strings.HasPrefix(subject, "$JS.") || strings.HasPrefix(subject, "$SYS."):
		return fmt.Errorf("nats: subject %q is in the server's API namespace", subject)
	}
	for _, tok := range strings.Split(subject, ".") {
		switch tok {
		case "":
			return fmt.Errorf("nats: subject %q has an empty token", subject)
		case "*", ">":
			return fmt.Errorf("nats: subject %q contains the wildcard token %q", subject, tok)
		}
	}
	return nil
}

// ValidateTopic implements mirror.TopicValidator.
func (p *Publisher) ValidateTopic(subject string) error { return ValidateTopic(subject) }

var _ mirror.TopicValidator = (*Publisher)(nil)
