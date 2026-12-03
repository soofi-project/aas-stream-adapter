package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"

	"github.com/FriedJannik/aas-go-sdk/verification"
	"gopkg.in/yaml.v3"

	"github.com/soofi-project/aas-stream-adapter/internal/aasref"
)

// SinksFileVersion is the only sinks-file schema version Load accepts.
const SinksFileVersion = 1

// sinkNamePattern restricts sink names to what is safe in logs, metric
// labels and client ids.
var sinkNamePattern = regexp.MustCompile(`^[a-z0-9._-]+$`)

// SinksConfig is the sink map of cmd/bridge, loaded from the YAML file named
// by SINKS_FILE: named sinks, each selected by the messageBroker references
// listed for it, and a default sink for every event whose BasicEventElement
// names no broker or one no sink lists.
//
// A reference is matched by value, by the canonical key of
// aasref.ReferenceKey: the reference type and every key's type and value in
// order. The read paths compute a BasicEventElement's messageBroker key with
// the same function, so a reference copied from the model matches.
type SinksConfig struct {
	// Path is the file the map was loaded from, for messages.
	Path string
	// Default names the sink that takes every event no reference selects.
	Default string
	// Sinks lists the sinks in file order.
	Sinks []SinkEntry
	// Warnings lists accepted but suspicious settings, for the binary to log.
	Warnings []string

	byKey map[string]int
}

// SinkEntry is one named sink of the map.
type SinkEntry struct {
	// Name identifies the sink in logs and in the default setting.
	Name string
	// Sink is the connection, configured as SINK_TYPE, SINK_URL and
	// SINK_TOPIC configure the single sink.
	Sink SinkConfig
	// References are the canonical keys (aasref.ReferenceKey) of the
	// messageBroker references that select this sink.
	References []string
}

// DefaultEntry returns the default sink.
func (c *SinksConfig) DefaultEntry() SinkEntry {
	for _, e := range c.Sinks {
		if e.Name == c.Default {
			return e
		}
	}
	return SinkEntry{}
}

// Lookup returns the sink a messageBroker reference key selects. False for
// the empty key and for a key no sink lists: the caller then uses the
// default.
func (c *SinksConfig) Lookup(brokerKey string) (SinkEntry, bool) {
	if brokerKey == "" {
		return SinkEntry{}, false
	}
	i, ok := c.byKey[brokerKey]
	if !ok {
		return SinkEntry{}, false
	}
	return c.Sinks[i], true
}

// sinksFile is the YAML schema. Every level is a struct, so the decoder's
// KnownFields rejects a misspelt field anywhere, references included.
type sinksFile struct {
	Version int             `yaml:"version"`
	Default string          `yaml:"default"`
	Sinks   []sinkFileEntry `yaml:"sinks"`
}

type sinkFileEntry struct {
	Name       string              `yaml:"name"`
	Type       string              `yaml:"type"`
	URL        string              `yaml:"url"`
	Topic      string              `yaml:"topic"`
	References []referenceFileForm `yaml:"references"`
}

// referenceFileForm is a Reference in its AAS JSON shape, written as YAML.
// referredSemanticId is accepted so a reference copied from the model loads,
// and ignored, as aasref.ReferenceKey ignores it: it describes the target,
// it does not identify it.
type referenceFileForm struct {
	Type               string        `yaml:"type"`
	Keys               []keyFileForm `yaml:"keys"`
	ReferredSemanticID yaml.Node     `yaml:"referredSemanticId"`
}

type keyFileForm struct {
	Type  string `yaml:"type"`
	Value string `yaml:"value"`
}

// LoadSinksFile reads and validates the sink map at path. Every error names
// the file and, where it applies, the sink, so a deployment learns at
// startup what to fix.
func LoadSinksFile(path string) (*SinksConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: SINKS_FILE: %w", err)
	}
	fail := func(format string, args ...any) error {
		return fmt.Errorf("config: SINKS_FILE %s: "+format, append([]any{path}, args...)...)
	}

	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var f sinksFile
	if err := dec.Decode(&f); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fail("the file is empty")
		}
		return nil, fail("%s", explainDecodeError(err))
	}
	// A second YAML document would otherwise be dropped without a word.
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, fail("the file must hold exactly one YAML document")
	}
	if f.Version != SinksFileVersion {
		return nil, fail("version %d is not supported (want %d)", f.Version, SinksFileVersion)
	}
	if len(f.Sinks) == 0 {
		return nil, fail("no sinks")
	}

	c := &SinksConfig{Path: path, Default: f.Default, byKey: map[string]int{}}
	names := map[string]bool{}
	// The bridge publishes to the topic a BasicEventElement names, so two
	// sinks on one broker reach the same destinations: with the same default
	// topic they are one sink twice (an error), with different default
	// topics they differ only for elements without messageTopic (a warning).
	type server struct {
		typ SinkType
		url string
	}
	type endpoint struct {
		server
		topic string
	}
	endpoints := map[endpoint]string{}
	servers := map[server]string{}
	for i, s := range f.Sinks {
		if s.Name == "" {
			return nil, fail("sink %d has no name", i+1)
		}
		if !sinkNamePattern.MatchString(s.Name) {
			return nil, fail("sink name %q is invalid (want lower-case letters, digits, '.', '_' or '-')", s.Name)
		}
		if names[s.Name] {
			return nil, fail("sink name %q is used twice", s.Name)
		}
		names[s.Name] = true

		typ := SinkType(strings.ToLower(strings.TrimSpace(s.Type)))
		switch typ {
		case SinkNATS, SinkMQTT, SinkKafka:
		case SinkHTTP:
			return nil, fail("sink %q: type http is not supported in a sink map: the bridge resumes from a checkpoint, which the http sink cannot store", s.Name)
		case "":
			return nil, fail("sink %q has no type (want nats, mqtt or kafka)", s.Name)
		default:
			return nil, fail("sink %q: invalid type %q (want nats, mqtt or kafka)", s.Name, s.Type)
		}
		url := strings.TrimSpace(s.URL)
		if url == "" {
			return nil, fail("sink %q has no url", s.Name)
		}
		topic := strings.TrimSpace(s.Topic)
		srv := server{typ, normaliseSinkURL(typ, url)}
		ep := endpoint{srv, topic}
		if other, dup := endpoints[ep]; dup {
			return nil, fail("sinks %q and %q name the same %s server and topic", other, s.Name, typ)
		}
		endpoints[ep] = s.Name
		if other, dup := servers[srv]; dup {
			c.Warnings = append(c.Warnings, fmt.Sprintf(
				"sinks file: sinks %q and %q use the same %s server and reach the same messageTopic destinations; they differ only in the default topic", other, s.Name, typ))
		} else {
			servers[srv] = s.Name
		}

		entry := SinkEntry{Name: s.Name, Sink: SinkConfig{Type: typ, URL: url, Topic: topic}}
		for j, r := range s.References {
			key, err := referenceKeyFromFile(r)
			if err != nil {
				return nil, fail("sink %q: reference %d: %v", s.Name, j+1, err)
			}
			if prev, dup := c.byKey[key]; dup {
				if f.Sinks[prev].Name == s.Name {
					return nil, fail("sink %q lists reference %s twice", s.Name, aasref.DescribeReferenceKey(key))
				}
				return nil, fail("reference %s is listed under sinks %q and %q", aasref.DescribeReferenceKey(key), f.Sinks[prev].Name, s.Name)
			}
			c.byKey[key] = i
			entry.References = append(entry.References, key)
		}
		c.Sinks = append(c.Sinks, entry)
	}

	if c.Default == "" {
		return nil, fail("default is required: it names the sink for events whose messageBroker no sink lists")
	}
	if !names[c.Default] {
		return nil, fail("default %q names no sink", c.Default)
	}
	for _, e := range c.Sinks {
		if e.Name != c.Default && len(e.References) == 0 {
			c.Warnings = append(c.Warnings, fmt.Sprintf(
				"sinks file: sink %q lists no references and is not the default: no event can reach it", e.Name))
		}
	}
	return c, nil
}

// referenceKeyFromFile validates a reference from the file strictly and
// returns its canonical key. aasref.ReferenceKey repairs what Part 1 does
// not allow (it skips an empty key, infers a missing type), which suits
// references read from a backend but would let a configuration typo match a
// different reference, so the file is held to Part 1 before the key is built.
func referenceKeyFromFile(r referenceFileForm) (string, error) {
	if r.Type == "" {
		return "", errors.New("type is required (ModelReference or ExternalReference)")
	}
	if len(r.Keys) == 0 {
		return "", errors.New("keys must contain at least one key")
	}
	keys := make([]any, len(r.Keys))
	for i, k := range r.Keys {
		if k.Type == "" || strings.TrimSpace(k.Value) == "" {
			return "", fmt.Errorf("key %d needs a type and a value", i+1)
		}
		// The read paths do not trim, so a padded value could never match.
		if k.Value != strings.TrimSpace(k.Value) {
			return "", fmt.Errorf("key %d: value %q has leading or trailing whitespace", i+1, k.Value)
		}
		keys[i] = map[string]any{"type": k.Type, "value": k.Value}
	}
	ref, err := aasref.TypedReference(map[string]any{"type": r.Type, "keys": keys})
	if err != nil {
		return "", err
	}
	var problems []string
	verification.Verify(ref, func(e *verification.VerificationError) bool {
		problems = append(problems, strings.TrimSpace(e.PathString()+" "+e.Message))
		return false
	})
	if len(problems) > 0 {
		return "", fmt.Errorf("not a valid Reference: %s", strings.Join(problems, "; "))
	}
	key := aasref.ReferenceKeyFromSDK(ref)
	var form struct {
		Keys [][2]string `json:"keys"`
	}
	if key == "" || json.Unmarshal([]byte(key), &form) != nil || len(form.Keys) != len(r.Keys) {
		return "", errors.New("the reference does not survive canonicalisation unchanged")
	}
	return key, nil
}

// explainDecodeError rewrites the one unknown field a deployment is likely to
// try, a per-sink encoding, and keeps every other message of the decoder,
// line numbers included.
func explainDecodeError(err error) string {
	var te *yaml.TypeError
	if !errors.As(err, &te) {
		return err.Error()
	}
	msgs := make([]string, len(te.Errors))
	for i, m := range te.Errors {
		if strings.HasSuffix(m, "field encoding not found in type config.sinkFileEntry") {
			m = strings.TrimSuffix(m, "field encoding not found in type config.sinkFileEntry") +
				"encoding is not set per sink: PAYLOAD_ENCODING applies to every sink"
		}
		msgs[i] = m
	}
	return strings.Join(msgs, "; ")
}

// normaliseSinkURL is the form two sink URLs are compared in. Each server is
// completed as its client library completes it (normaliseServer), and the
// server lists of Kafka and NATS, which both libraries split at commas, are
// sorted.
func normaliseSinkURL(typ SinkType, raw string) string {
	parts := []string{raw}
	if typ == SinkKafka || typ == SinkNATS {
		parts = strings.Split(raw, ",")
	}
	servers := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			servers = append(servers, normaliseServer(typ, p))
		}
	}
	sort.Strings(servers)
	return strings.Join(servers, ",")
}

// mqttSchemes maps each scheme paho accepts to the transport it dials.
var mqttSchemes = map[string]string{
	"tcp": "tcp", "mqtt": "tcp",
	"ssl": "ssl", "tls": "ssl", "mqtts": "ssl", "mqtt+ssl": "ssl", "tcps": "ssl",
}

// normaliseServer completes one server address as the client library does:
// kafka-go fills in port 9092, nats.go adds the scheme nats:// and the port
// 4222 (80 for ws, 443 for wss), paho adds the scheme tcp:// but no port.
// Scheme and host are case-folded. User info stays as written: two NATS
// users may belong to different accounts, which are separate subject
// namespaces.
func normaliseServer(typ SinkType, s string) string {
	s = strings.TrimRight(s, "/")
	if typ == SinkKafka {
		host, port, err := net.SplitHostPort(s)
		if err != nil {
			host, port = s, "9092"
		}
		return net.JoinHostPort(strings.ToLower(host), port)
	}
	if !strings.Contains(s, "://") {
		if typ == SinkNATS {
			s = "nats://" + s
		} else {
			s = "tcp://" + s
		}
	}
	u, err := url.Parse(s)
	if err != nil {
		// The client rejects it at connect; compare it as written.
		return strings.ToLower(s)
	}
	u.Scheme = strings.ToLower(u.Scheme)
	if typ == SinkMQTT {
		if transport, ok := mqttSchemes[u.Scheme]; ok {
			u.Scheme = transport
		}
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if port == "" && typ == SinkNATS {
		switch u.Scheme {
		case "ws":
			port = "80"
		case "wss":
			port = "443"
		default:
			port = "4222"
		}
	}
	u.Host = host
	if port != "" {
		u.Host = net.JoinHostPort(host, port)
	}
	return u.String()
}
