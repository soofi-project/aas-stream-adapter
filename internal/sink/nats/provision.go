package nats

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

// ensureStream makes sure a stream named name exists and captures subject.
//
// An existing stream is used as it is: its limits, retention, replicas and
// description may have been set by the operator, and CreateOrUpdateStream with
// only name and subjects would reset all of them to the defaults on every
// start. Only a missing subject is added, by updating the fetched
// configuration in full, and logged: a subject is never removed, so after
// SINK_TOPIC changes the stream keeps capturing the old subject as well until
// the operator removes it. A stream that does not exist is created with
// defaults.
func ensureStream(ctx context.Context, js jetstream.JetStream, log *slog.Logger, name, subject string) error {
	for range 2 {
		s, err := js.Stream(ctx, name)
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}})
			if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
				continue // created concurrently: look it up again
			}
			return err
		}
		if err != nil {
			return err
		}
		cfg := s.CachedInfo().Config
		if slices.ContainsFunc(cfg.Subjects, func(f string) bool { return subjectMatches(f, subject) }) {
			return nil
		}
		log.Warn("nats: adding subject to existing stream; its other subjects stay captured",
			"stream", name, "subject", subject, "existing_subjects", cfg.Subjects)
		cfg.Subjects = append(cfg.Subjects, subject)
		_, err = js.UpdateStream(ctx, cfg)
		return err
	}
	return jetstream.ErrStreamNameAlreadyInUse
}

// ensureKV opens the KV bucket, or creates it with History 1 when it does not
// exist. Like ensureStream, an existing bucket keeps its configuration.
func ensureKV(ctx context.Context, js jetstream.JetStream, bucket string) (jetstream.KeyValue, error) {
	for range 2 {
		kv, err := js.KeyValue(ctx, bucket)
		if !errors.Is(err, jetstream.ErrBucketNotFound) {
			return kv, err
		}
		kv, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: bucket, History: 1})
		if errors.Is(err, jetstream.ErrBucketExists) {
			continue // created concurrently: open it
		}
		return kv, err
	}
	return nil, jetstream.ErrBucketExists
}

// subjectMatches reports whether filter, which may contain the wildcards "*"
// and ">", captures subject.
func subjectMatches(filter, subject string) bool {
	f := strings.Split(filter, ".")
	s := strings.Split(subject, ".")
	for i, tok := range f {
		if tok == ">" {
			return len(s) > i
		}
		if i >= len(s) || (tok != "*" && tok != s[i]) {
			return false
		}
	}
	return len(f) == len(s)
}
