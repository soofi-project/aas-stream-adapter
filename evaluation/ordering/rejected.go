package ordering

import (
	"bytes"
	"fmt"
	"os/exec"
)

// basyxPublishFailure is the line BaSyx Java's MQTT repository feature logs
// when a publish fails (MqttSubmodelRepository.sendMqttMessage). The feature
// publishes inside the request path after the write has committed, catches the
// MqttException and logs this line, so the event is never sent while the
// commit stands: a dual-write loss at publish time, separate from the read-back
// loss the defect counters attribute. Under concurrency the usual cause is
// Paho's "Too many publishes in progress" (its window of QoS 1 publishes in
// flight is full); counting the logged line rather than that exception counts
// every swallowed publish failure, whatever its cause.
//
// The wording moved between releases: milestone-10 logs "Could not send mqtt
// message", milestone-14 and later (MqttEventPublisher.publish) log "Could not
// send MQTT message to topic '<topic>'". The match is therefore on the common
// prefix, case-insensitively, so a version bump cannot silently zero the count.
const basyxPublishFailure = "could not send mqtt message"

// CountRejectedPublishes counts the publish failures BaSyx logged in log.
// Each failure logs the line once, followed by a stack trace whose lines do
// not repeat it.
func CountRejectedPublishes(log []byte) int {
	return bytes.Count(bytes.ToLower(log), []byte(basyxPublishFailure))
}

// RejectCounter attributes BaSyx' rejected publishes to cells: each call to
// New returns how many failures the container logged since the previous call.
//
// It reads the whole log and differences the total rather than using
// `docker logs --since`, which is second-granular and would split or repeat a
// failure at a cell boundary. A recreated container (new StartedAt) restarts
// the count from zero.
type RejectCounter struct {
	container string
	startedAt string
	seen      int
	err       error
}

// NewRejectCounter returns a counter over the named container's log.
func NewRejectCounter(container string) *RejectCounter {
	return &RejectCounter{container: container}
}

// New returns the publish failures logged since the previous call. The first
// call returns everything logged so far, so the caller drains it before the
// first measured cell.
func (c *RejectCounter) New() (int, error) {
	if c.err != nil {
		return 0, c.err
	}
	started, err := containerStartedAt(c.container)
	if err != nil {
		c.err = err
		return 0, err
	}
	if started != c.startedAt {
		c.startedAt = started
		c.seen = 0
	}
	// CombinedOutput: Spring Boot logs to stdout, but a log driver or a
	// changed appender may move it to stderr; reading both cannot miss it.
	out, err := exec.Command("docker", "logs", c.container).CombinedOutput()
	if err != nil {
		c.err = fmt.Errorf("ordering: docker logs %s: %w", c.container, err)
		return 0, c.err
	}
	return c.advance(CountRejectedPublishes(out)), nil
}

// advance records total as the count seen so far and returns the increase.
// A total below the previous one (log rotated without a restart) counts from
// zero rather than returning a negative delta.
func (c *RejectCounter) advance(total int) int {
	if total < c.seen {
		c.seen = 0
	}
	delta := total - c.seen
	c.seen = total
	return delta
}

// containerStartedAt returns the container's State.StartedAt, which changes
// when compose recreates or restarts it.
func containerStartedAt(container string) (string, error) {
	out, err := exec.Command("docker", "inspect", "-f", "{{.State.StartedAt}}", container).Output()
	if err != nil {
		return "", fmt.Errorf("ordering: docker inspect %s: %w", container, err)
	}
	return string(bytes.TrimSpace(out)), nil
}

// rejectConsistent reports whether the BaSyx arm's events and its rejected
// publishes account for every commit. A shortfall means something besides the
// publisher dropped messages (the broker or the subscription), so the cell's
// loss can no longer be split into rejected publishes and read-back loss.
func rejectConsistent(commits, events, rejected int) bool {
	return events+rejected == commits
}
