package nats

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
)

// ValidateTopic reports whether NATS JetStream accepts subject for a publish:
// non-empty, no whitespace, and no empty token (a leading, trailing or doubled
// '.'). The server rejects anything else ("invalid subject"). Wildcard tokens
// are left to the server, which accepts publishes on them.
func ValidateTopic(subject string) error {
	if subject == "" {
		return fmt.Errorf("nats: empty subject")
	}
	if i := strings.IndexFunc(subject, unicode.IsSpace); i >= 0 {
		return fmt.Errorf("nats: subject %q contains whitespace", subject)
	}
	for _, tok := range strings.Split(subject, ".") {
		if tok == "" {
			return fmt.Errorf("nats: subject %q has an empty token", subject)
		}
	}
	return nil
}

// ValidateTopic implements mirror.TopicValidator.
func (p *Publisher) ValidateTopic(subject string) error { return ValidateTopic(subject) }

var _ mirror.TopicValidator = (*Publisher)(nil)
