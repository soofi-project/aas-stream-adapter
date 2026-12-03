// Package redact removes credentials from URLs before they are logged or
// wrapped into errors.
package redact

import (
	"net/url"
	"strings"
)

// URL returns s with the password of every URL in it replaced by "xxxxx", and
// a user given without password, which NATS reads as a token, as well.
// s may be a comma-separated list of URLs, as NATS server settings are. It is
// split only at a comma followed by a scheme, since a password may itself
// contain commas. A part that does not parse as a URL keeps only what follows
// its last "@", so a malformed URL cannot leak its credentials either.
func URL(s string) string {
	parts := splitList(s)
	for i, p := range parts {
		parts[i] = one(p)
	}
	return strings.Join(parts, ",")
}

// splitList splits s at every comma that begins a new "scheme://" URL.
func splitList(s string) []string {
	var parts []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' && startsWithScheme(s[i+1:]) {
			parts = append(parts, s[start:i])
			start = i + 1
		}
	}
	return append(parts, s[start:])
}

// startsWithScheme reports whether s begins with an RFC 3986 scheme and "://".
func startsWithScheme(s string) bool {
	i := strings.Index(s, "://")
	if i <= 0 {
		return false
	}
	for j, r := range s[:i] {
		letter := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
		if !letter && (j == 0 || !((r >= '0' && r <= '9') || r == '+' || r == '-' || r == '.')) {
			return false
		}
	}
	return true
}

func one(s string) string {
	if !strings.Contains(s, "@") {
		return s
	}
	if u, err := url.Parse(strings.TrimSpace(s)); err == nil {
		if u.User == nil {
			return s // the "@" is in the path or query, not in userinfo
		}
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
