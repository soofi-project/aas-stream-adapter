package redact

import (
	"strings"
	"testing"
)

func TestURL(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"http://alice:s3cret@example.com:8080/events", "http://alice:xxxxx@example.com:8080/events"},
		{"tcp://bob:pw@broker:1883", "tcp://bob:xxxxx@broker:1883"},
		{"nats://u:p@h1:4222,nats://h2:4222", "nats://u:xxxxx@h1:4222,nats://h2:4222"},
		{"http://example.com/events", "http://example.com/events"},
		{"nats://token@h1:4222", "nats://xxxxx@h1:4222"},
		{"http://alice:s3cret@exa mple.com:bad", "http://xxxxx@exa mple.com:bad"},
		{"", ""},
		{"nats://u:p,w@host:4222", "nats://u:xxxxx@host:4222"},
		{"nats://u:p,w@h1:4222,tls://v:q@h2:4222", "nats://u:xxxxx@h1:4222,tls://v:xxxxx@h2:4222"},
		{"http://host/hook?mail=a@b.example", "http://host/hook?mail=a@b.example"},
		{"h1:4222,h2:4222", "h1:4222,h2:4222"},
	} {
		got := URL(c.in)
		if got != c.want {
			t.Errorf("URL(%q) = %q, want %q", c.in, got, c.want)
		}
		if strings.Contains(got, "s3cret") || strings.Contains(got, ":p,") {
			t.Errorf("URL(%q) leaks the password: %q", c.in, got)
		}
	}
}
