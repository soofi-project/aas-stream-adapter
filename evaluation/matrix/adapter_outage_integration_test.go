//go:build integration

package matrix

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// Phases of TestAdapterMongoBrokerOutageAndCrash, as write indexes (1-based,
// inclusive). The writes are sequential, so commit order is write order.
const (
	outageWrites       = 300
	outagePauseAfter   = 60  // Kafka paused after this write...
	outageResumeAfter  = 140 // ...and unpaused after this one (plus outageHold)
	outageKillAfter    = 200 // adapter killed after this write...
	outageRestartAfter = 260 // ...and restarted after this one
	outageHold         = 45 * time.Second
	outageValueBase    = 1000
	// outageCatchUp bounds each wait for the adapter to deliver a phase's last
	// value. It covers the adapter's exit after a failed publish: the process
	// exits only once kafka-go's in-flight batch gives up or succeeds (up to 10
	// attempts of up to 10 s each, starting with the batch), which can take
	// well over the 30 s publish timeout.
	outageCatchUp = 4 * time.Minute
)

// TestAdapterMongoBrokerOutageAndCrash drives the failure modes the evaluation
// contrasts with the dual write: the broker becoming unreachable while the
// database keeps committing, and the adapter process dying while writes go on.
//
// One element receives outageWrites sequential value PATCHes through the REST
// API, in phases that are kept apart by waiting, before each phase change,
// until the previous phase's last value is on the topic:
//
//  1. writes 1..60 with everything up;
//  2. Kafka paused (docker pause, so the mapped ports survive), writes
//     61..140, then held paused for outageHold in all, then unpaused;
//  3. writes 141..200, then the adapter process is hard-killed (exec's context
//     cancel), writes 201..260 while it is down, then a new process is started
//     against the same checkpoint topic;
//  4. writes 261..300.
//
// The hold exceeds the adapter's publish timeout (30 s, mirror's
// defaultPublishTimeout). A publish that times out ends the pipeline and the
// process exits non-zero, so the outage normally reaches the adapter's failure
// path rather than only stalling a publish. Only the publish has that
// timeout: a checkpoint store caught by the pause (same broker) waits it out
// and the adapter keeps running, so "exited during outage: no" is a possible
// outcome of a correct run, which the report states rather than fails on. Whenever the test finds the process
// exited outside the planned kill, it restarts it against the same checkpoint,
// as a supervisor (compose: restart unless-stopped) would, and reports the
// exit with the error line from its stderr. That exit, not a timestamp, is the
// evidence that the outage reached the adapter: record timestamps here are the
// producer's CreateTime and say nothing about when the broker appended.
//
// Scored against the writes themselves, which are the commit order: every value
// must arrive (no loss) and the first arrival of each value must be in commit
// order. Duplicates are counted and reported, not failed: they can come from
// the replay after a restart and from kafka-go's own retries of a write the
// paused broker received but had not acknowledged (the writer is not
// idempotent).
//
// BaSyx Java's own Kafka feature is off here. Its publish runs inside the
// request, so a paused broker would stall or fail the writes themselves, and
// the outage has to hit the publisher while the database keeps committing.
//
// The run writes its evidence to OUTAGE_REPORT_OUT if set.
func TestAdapterMongoBrokerOutageAndCrash(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t)
	const topic = "matrix-outage-events"
	const cpTopic = "matrix-outage-cp"
	createKafkaTopic(t, in.brokers, topic)
	createKafkaTopic(t, in.brokers, cpTopic)

	bin := buildAdapter(ctx, t)
	p := startAdapter(ctx, t, bin, in, topic, cpTopic)
	api := NewBasyxAPI(in.basyxURL)

	id := fmt.Sprintf("https://example.com/sm/outage-%d", time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(id, "0")); err != nil {
		t.Fatalf("seed: %v", err)
	}
	// Warm up: the change stream is live once a PATCH of the seed comes back.
	warm := 0
	eventually(t, 120*time.Second, func() error {
		if p.hasExited() {
			return fmt.Errorf("adapter exited during warmup\nstderr: %s", p.stderrForDiagnostics())
		}
		warm++
		if err := api.PatchElementValue(id, fmt.Sprint(warm), "Prop1"); err != nil {
			return err
		}
		if len(MessagesAbout(drainKafkaMessages(ctx, in.brokers, topic, time.Second), id)) == 0 {
			return fmt.Errorf("no adapter event about %s yet", id)
		}
		return nil
	})

	var log []string
	note := func(format string, args ...any) {
		line := fmt.Sprintf("%s  "+format, append([]any{time.Now().Format("15:04:05.000")}, args...)...)
		log = append(log, line)
		t.Log(line)
	}
	var exits []string
	ensureRunning := func(phase string) {
		if !p.hasExited() {
			return
		}
		errLine := lastErrorLine(p.stderrSnapshot())
		exits = append(exits, fmt.Sprintf("%s: %s", phase, errLine))
		note("adapter exited (%s): %s; restarting it against the same checkpoint", phase, errLine)
		p = startAdapter(ctx, t, bin, in, topic, cpTopic)
	}
	waitDelivered := func(phase string, v int64) {
		eventually(t, outageCatchUp, func() error {
			ensureRunning(phase)
			for _, got := range outageValues(t, drainKafkaMessages(ctx, in.brokers, topic, 2*time.Second), id) {
				if got == v {
					return nil
				}
			}
			return fmt.Errorf("%s: value %d not delivered yet", phase, v)
		})
		note("%s: value %d delivered", phase, v)
	}
	write := func(from, to int) {
		for i := from; i <= to; i++ {
			if err := api.PatchElementValue(id, fmt.Sprint(outageValueBase+i), "Prop1"); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
		}
	}

	paused := false
	unpause := func() {
		if paused {
			dockerCLI(t, "unpause", in.kafkaContainerID)
			paused = false
		}
	}
	t.Cleanup(unpause)

	write(1, outagePauseAfter)
	waitDelivered("before the outage", outageValueBase+outagePauseAfter)

	dockerCLI(t, "pause", in.kafkaContainerID)
	paused = true
	pausedAt := time.Now()
	note("kafka paused after write %d", outagePauseAfter)
	write(outagePauseAfter+1, outageResumeAfter)
	note("writes %d..%d committed while kafka was paused", outagePauseAfter+1, outageResumeAfter)
	time.Sleep(time.Until(pausedAt.Add(outageHold)))
	unpause()
	note("kafka unpaused after %s", time.Since(pausedAt).Round(time.Millisecond))
	exitsBefore := len(exits)
	waitDelivered("broker outage", outageValueBase+outageResumeAfter)
	outageExit := len(exits) > exitsBefore

	write(outageResumeAfter+1, outageKillAfter)
	waitDelivered("before the kill", outageValueBase+outageKillAfter)
	p.stop()
	if !p.hasExited() {
		t.Fatalf("adapter did not exit after the kill; refusing to start a second process")
	}
	note("adapter killed after write %d", outageKillAfter)
	write(outageKillAfter+1, outageRestartAfter)
	p = startAdapter(ctx, t, bin, in, topic, cpTopic)
	note("adapter restarted after write %d (writes %d..%d committed while it was down)",
		outageRestartAfter, outageKillAfter+1, outageRestartAfter)
	waitDelivered("crash", outageValueBase+outageRestartAfter)

	write(outageRestartAfter+1, outageWrites)
	waitDelivered("after the crash", outageValueBase+outageWrites)

	// Let a replay finish before counting.
	time.Sleep(5 * time.Second)
	values := outageValues(t, drainKafkaMessages(ctx, in.brokers, topic, 2*time.Second), id)
	s := scoreOutage(values, outageValueBase+1, outageValueBase+outageWrites)
	report := renderOutageReport(s, outageExit, exits, log)
	t.Logf("\n%s", report)
	if out := os.Getenv("OUTAGE_REPORT_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(report), 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
	}
	if len(s.lost) > 0 {
		t.Errorf("lost %d of %d committed values: %v", len(s.lost), outageWrites, s.lost)
	}
	if s.inversions > 0 {
		t.Errorf("first arrivals out of commit order: %d inverted adjacent pairs", s.inversions)
	}
}

// lastErrorLine picks the adapter's last ERROR record (slog JSON on stderr),
// else the last line, so the report shows why the process exited.
func lastErrorLine(stderr string) string {
	lines := strings.Split(strings.TrimSpace(stderr), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], `"level":"ERROR"`) {
			return strings.TrimSpace(lines[i])
		}
	}
	return strings.TrimSpace(lines[len(lines)-1])
}

// outageValues extracts the Prop1 values of the adapter's events about
// submodelID, in broker order. Warmup values at or below outageValueBase are
// dropped. The payload is the element itself (element-granular) or, as a
// fallback, the whole submodel, whose Prop1 is then read.
func outageValues(t *testing.T, msgs []kafka.Message, submodelID string) []int64 {
	t.Helper()
	var out []int64
	for _, m := range MessagesAbout(msgs, submodelID) {
		pl := decodePayload(t, m)
		body, _ := pl.Payload.(map[string]any)
		if body == nil {
			continue
		}
		elem := body
		if body["idShort"] != "Prop1" {
			if elem = payloadElementAt(body["submodelElements"], []string{"Prop1"}); elem == nil {
				continue
			}
		}
		raw, _ := elem["value"].(string)
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			continue // a deletion or a non-probe value
		}
		if v > outageValueBase {
			out = append(out, v)
		}
	}
	return out
}

func renderOutageReport(s outageScore, outageExit bool, exits, log []string) string {
	var b strings.Builder
	b.WriteString("# Adapter under broker outage and crash (generated)\n\n")
	b.WriteString("Generated by `TestAdapterMongoBrokerOutageAndCrash` (`evaluation/matrix/`). ")
	fmt.Fprintf(&b, "%d sequential value PATCHes on one element. Kafka paused after write %d for %s in all (writes %d..%d committed meanwhile). ",
		outageWrites, outagePauseAfter, outageHold, outagePauseAfter+1, outageResumeAfter)
	fmt.Fprintf(&b, "Adapter hard-killed after write %d and restarted after write %d. ", outageKillAfter, outageRestartAfter)
	b.WriteString("Each phase starts only once the previous phase's last value is on the topic. ")
	b.WriteString("The hold exceeds the adapter's 30 s publish timeout. Duplicates are reported, not failed.\n\n")
	b.WriteString("| Committed | Delivered | Distinct | Duplicates | Lost | First arrivals out of order | Adapter exited during outage | Unplanned exits |\n|---|---|---|---|---|---|---|---|\n")
	fmt.Fprintf(&b, "| %d | %d | %d | %d | %d | %d | %s | %d |\n\n",
		outageWrites, s.delivered, s.distinct, s.duplicates, len(s.lost), s.inversions, yesNo(outageExit), len(exits))
	if len(exits) > 0 {
		b.WriteString("Unplanned exits (phase: last error line on stderr):\n\n")
		for _, e := range exits {
			fmt.Fprintf(&b, "- %s\n", strings.ReplaceAll(e, "\n", " "))
		}
		b.WriteString("\n")
	}
	b.WriteString("Timeline:\n\n")
	for _, l := range log {
		fmt.Fprintf(&b, "- %s\n", strings.ReplaceAll(l, "\n", " "))
	}
	return b.String()
}

func dockerCLI(t *testing.T, args ...string) {
	t.Helper()
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}
