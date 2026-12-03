// Package redact removes credentials from URLs before they are logged or
// wrapped into errors.
package redact

import (
	"net/url"
	"strings"
)

// URL returns s with the password of every URL in it replaced by "xxxxx", and
// a user given without password, which NATS reads as a token, as well.
// s may be a comma-separated list, as NATS and Kafka broker settings are.
// A part that does not parse as a URL keeps only what follows its last "@",
// so a malformed URL cannot leak its credentials either.
func URL(s string) string {
	parts := strings.Split(s, ",")
	for i, p := range parts {
		parts[i] = one(p)
	}
	return strings.Join(parts, ",")
}

func one(s string) string {
	if !strings.Contains(s, "@") {
		return s
	}
	if u, err := url.Parse(strings.TrimSpace(s)); err == nil && u.User != nil {
		if _, ok := u.User.Password(); ok {
			return u.Redacted()
		}
		// A user without password is a token (NATS), so it is secret too.
		u.User = url.User("xxxxx")
		return u.String()
	}
	// Unparseable: drop everything between the scheme and the last "@".
	scheme := ""
	rest := s
	if i := strings.Index(s, "://"); i >= 0 {
		scheme, rest = s[:i+3], s[i+3:]
	}
	return scheme + "xxxxx@" + rest[strings.LastIndex(rest, "@")+1:]
}
