//go:build integration

package matrix

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	natsclient "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	tcmongo "github.com/testcontainers/testcontainers-go/modules/mongodb"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Shared integration-test infrastructure for the matrix cells.
// Mirrors the layout of internal/itest (same BaSyx image, same database and
// collection names, same networked-mongo + directConnection pattern, same
// kafka-go reader/drain helpers), but re-implemented here because the
// evaluation module must not import internal/* (black-box-only).

const (
	basyxImage     = "eclipsebasyx/aas-environment:2.0.0-milestone-17"
	basyxPort      = "8081/tcp"
	basyxDB        = "aas-itest"
	basyxSMColl    = "submodel-repo"
	mongoNetworkAL = "mongo"
	mongoInternal  = "mongodb://" + mongoNetworkAL + ":27017/?directConnection=true"
	kafkaNetworkAL = "kafka"
	// kafkaInternal is the bootstrap address from inside the shared network —
	// host:port, not a listener URL, which is what bootstrap.servers expects.
	// The testcontainers Kafka module binds a second listener named BROKER on
	// 9092 alongside the host-facing one, so an in-network client reaches the
	// same broker the host tests drain.
	//
	// One subtlety when debugging a connection failure here: the alias gets the
	// client to the broker, but the broker then advertises BROKER as the
	// *container's own hostname*, not as this alias. That resolves only because
	// Docker registers container hostnames on user-defined networks.
	kafkaInternal = kafkaNetworkAL + ":9092"
	// basyxEventTopic is where BaSyx's own Kafka feature publishes. The
	// feature defaults to this topic and the default is deliberately not
	// overridden, matching the compose overlays.
	basyxEventTopic = "submodel-events"
)

// infraConfig collects the optional shaping startInfra accepts.
type infraConfig struct {
	basyxKafkaEventing bool
}

type infraOption func(*infraConfig)

// withBasyxKafkaEventing turns on BaSyx Java's own Kafka eventing feature, so
// the stack carries BOTH event mechanisms at once: BaSyx publishing to
// basyxEventTopic from inside the request path, and the CDC adapter publishing
// to its own topic from the oplog. That is what lets one mutation be observed
// by both and the two compared directly, rather than across separate runs.
//
// It also attaches Kafka to the shared network, which is otherwise unnecessary
// — the other cells reach the broker from the host only. The attachment is
// conditional for exactly that reason: giving the Kafka container a network
// alias changes how the module derives KAFKA_CONTROLLER_QUORUM_VOTERS, and
// there is no reason to put the passing cells through that change.
func withBasyxKafkaEventing() infraOption {
	return func(c *infraConfig) { c.basyxKafkaEventing = true }
}

// infra bundles the live host-reachable endpoints a matrix cell drives.
type infra struct {
	mongoHostURI string // directConnection URI from the host's perspective
	brokers      string // host bootstrap-servers (comma-joined) for kafka-go
	basyxURL     string // host base URL for the BasyxAPI helper
	// kafkaContainerID lets a cell pause and unpause the broker (docker
	// pause keeps the container's mapped ports, unlike a stop and start).
	kafkaContainerID string
}

// startInfra boots the canonical MongoDB + Kafka + BaSyx-Java triple on a
// shared Docker network and returns the host-reachable endpoints. All
// containers are torn down via t.Cleanup.
func startInfra(ctx context.Context, t *testing.T, opts ...infraOption) infra {
	t.Helper()

	var cfg infraConfig
	for _, opt := range opts {
		opt(&cfg)
	}

	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("matrix: create network: %v", err)
	}
	t.Cleanup(func() {
		if err := nw.Remove(context.Background()); err != nil {
			t.Logf("matrix: remove network: %v", err)
		}
	})

	mongoC, err := tcmongo.Run(ctx, "mongo:7",
		tcmongo.WithReplicaSet("rs0"),
		network.WithNetwork([]string{mongoNetworkAL}, nw),
	)
	if err != nil {
		t.Fatalf("matrix: start networked mongo: %v", err)
	}
	t.Cleanup(func() {
		if err := mongoC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate mongo: %v", err)
		}
	})
	rawURI, err := mongoC.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("matrix: mongo connection string: %v", err)
	}

	kafkaOpts := []testcontainers.ContainerCustomizer{}
	if cfg.basyxKafkaEventing {
		kafkaOpts = append(kafkaOpts, network.WithNetwork([]string{kafkaNetworkAL}, nw))
	}
	kafkaC, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.5.0", kafkaOpts...)
	if err != nil {
		t.Fatalf("matrix: start kafka: %v", err)
	}
	t.Cleanup(func() {
		if err := kafkaC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate kafka: %v", err)
		}
	})
	brokers, err := kafkaC.Brokers(ctx)
	if err != nil {
		t.Fatalf("matrix: kafka brokers: %v", err)
	}
	brokersJoined := strings.Join(brokers, ",")

	basyxEnv := map[string]string{
		"BASYX_BACKEND":           "MongoDB",
		"SPRING_MONGODB_URI":      mongoInternal,
		"SPRING_MONGODB_DATABASE": basyxDB,
	}
	if cfg.basyxKafkaEventing {
		basyxEnv["BASYX_SUBMODELREPOSITORY_FEATURE_KAFKA_ENABLED"] = "true"
		basyxEnv["SPRING_KAFKA_BOOTSTRAP_SERVERS"] = kafkaInternal
	}

	basyxC, err := testcontainers.Run(ctx, basyxImage,
		testcontainers.WithExposedPorts(basyxPort),
		network.WithNetwork([]string{"basyx"}, nw),
		testcontainers.WithEnv(basyxEnv),
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/shells").
				WithPort(basyxPort).
				WithStatusCodeMatcher(func(s int) bool { return s == http.StatusOK }).
				WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("matrix: start basyx: %v", err)
	}
	t.Cleanup(func() {
		if err := basyxC.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate basyx: %v", err)
		}
	})
	host, err := basyxC.Host(ctx)
	if err != nil {
		t.Fatalf("matrix: basyx host: %v", err)
	}
	port, err := basyxC.MappedPort(ctx, basyxPort)
	if err != nil {
		t.Fatalf("matrix: basyx mapped port: %v", err)
	}

	return infra{
		mongoHostURI:     forceDirectConnection(t, rawURI),
		brokers:          brokersJoined,
		basyxURL:         fmt.Sprintf("http://%s:%s", host, port.Port()),
		kafkaContainerID: kafkaC.GetContainerID(),
	}
}

// startNATS boots a NATS server with JetStream enabled via testcontainers and
// returns the connection URL. The container is terminated via t.Cleanup.
func startNATS(ctx context.Context, t *testing.T) string {
	t.Helper()
	container, err := tcnats.Run(ctx, "nats:2.10")
	if err != nil {
		t.Fatalf("matrix: start nats: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate nats: %v", err)
		}
	})
	url, err := container.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("matrix: nats connection string: %v", err)
	}
	return url
}

// startMQTT boots an Eclipse Mosquitto broker via testcontainers and returns
// its connection URL (e.g. "tcp://localhost:32789"). Mosquitto 2.x denies
// anonymous clients by default, so a minimal permissive config is written over
// the default one before the broker starts. Mirrors internal/itest/mqtt.go,
// re-implemented here because the evaluation module must not import internal/*.
// The container is terminated via t.Cleanup.
func startMQTT(ctx context.Context, t *testing.T) string {
	t.Helper()

	const config = "allow_anonymous true\nlistener 1883\n"
	container, err := testcontainers.Run(ctx, "eclipse-mosquitto:2.0.18",
		testcontainers.WithExposedPorts("1883/tcp"),
		// The stock image entrypoint just execs mosquitto, so a shell wrapper
		// is the simplest portable way to inject the config.
		testcontainers.WithCmd("/bin/sh", "-c",
			fmt.Sprintf("printf %q > /mosquitto/config/mosquitto.conf && exec mosquitto -c /mosquitto/config/mosquitto.conf", config)),
		testcontainers.WithWaitStrategy(wait.ForLog("running").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("matrix: start mosquitto: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("matrix: terminate mosquitto: %v", err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("matrix: mosquitto host: %v", err)
	}
	port, err := container.MappedPort(ctx, "1883")
	if err != nil {
		t.Fatalf("matrix: mosquitto mapped port: %v", err)
	}
	return fmt.Sprintf("tcp://%s:%s", host, port.Port())
}

// bridgeProc bundles a running bridge binary with its shutdown handle.
type bridgeProc struct {
	cmd      *exec.Cmd
	mu       sync.Mutex
	stderr   *bytes.Buffer
	done     bool
	exitErr  error
	cancel   context.CancelFunc
	doneCh   chan error
	stopOnce sync.Once
}

// buildBridge compiles ../../cmd/bridge into a fresh temporary binary.
func buildBridge(ctx context.Context, t *testing.T) string {
	t.Helper()
	repoRoot := repoRootDir(t)
	bin := filepath.Join(t.TempDir(), "bridge")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/bridge")
	cmd.Dir = repoRoot
	var buildOut bytes.Buffer
	cmd.Stdout = &buildOut
	cmd.Stderr = &buildOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("matrix: build bridge: %v\n%s", err, buildOut.String())
	}
	return bin
}

// startBridge runs the bridge binary with env wired to point at the live
// infra. extraEnv is overlaid last (nil is fine), so a caller can add
// EVENT_PERSPECTIVE=observable without a second
// constructor — mirrors startPostgresBridge's extraEnv parameter.
func startBridge(ctx context.Context, t *testing.T, bin string, mongoURI, natsURL, eventSubject, cpSubject string, extraEnv map[string]string) *bridgeProc {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(runCtx, bin)
	cmd.Env = flattenEnv(mergeEnv(map[string]string{
		"SOURCE_TYPE":           "mongodb",
		"SOURCE_ENTITY":         "submodel",
		"SOURCE_URI":            mongoURI,
		"SOURCE_DATABASE":       basyxDB,
		"SOURCE_COLLECTION":     basyxSMColl,
		"SINK_TYPE":             "nats",
		"SINK_URL":              natsURL,
		"SINK_TOPIC":            eventSubject,
		"CHECKPOINT_TYPE":       "nats",
		"CHECKPOINT_TOPIC":      cpSubject,
		"PAYLOAD_ENCODING":      "json",
		"INDEX_CHECKPOINT_PATH": filepath.Join(t.TempDir(), "bridge-index-cp"),
		"LOG_LEVEL":             "info",
	}, extraEnv))
	p := &bridgeProc{
		cmd:    cmd,
		stderr: &bytes.Buffer{},
		cancel: cancel,
		doneCh: make(chan error, 1),
	}
	cmd.Stderr = lockedWriter{buf: p.stderr, mu: &p.mu}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("matrix: start bridge: %v", err)
	}
	t.Cleanup(p.stop)
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.done = true
		p.exitErr = err
		p.mu.Unlock()
		p.doneCh <- err
	}()
	return p
}

// stop cancels the process and waits (up to 15s) for it to exit. Idempotent
// — safe to call directly (e.g. to release a PostgreSQL replication slot
// before starting the next bridge process against the same stack) and again
// via t.Cleanup, without the second call blocking for the full 15s on an
// already-drained doneCh.
func (p *bridgeProc) stop() {
	p.stopOnce.Do(func() {
		p.cancel()
		select {
		case <-p.doneCh:
		case <-time.After(15 * time.Second):
		}
	})
}

func (p *bridgeProc) hasExited() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done
}

// stderrSnapshot returns the captured stderr so far, guarded by mu (see
// lockedWriter). Used by waitForLogMarker as its startup barrier.
func (p *bridgeProc) stderrSnapshot() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stderr.String()
}

func (p *bridgeProc) stderrForDiagnostics() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.stderr.String()
	switch {
	case !p.done:
		return out
	case p.exitErr != nil:
		return out + fmt.Sprintf("\n[bridge exited: %v]", p.exitErr)
	default:
		return out + "\n[bridge exited cleanly (status 0)]"
	}
}

// forceDirectConnection rewrites a replica-set connection string to a single
// directConnection seed — the testcontainers mongodb module otherwise returns
// ?replicaSet=rs0, which triggers member discovery against the container's
// internal IP (unroutable from the host). Mirrors internal/itest/network.go.
func forceDirectConnection(t *testing.T, uri string) string {
	t.Helper()
	u, err := url.Parse(uri)
	if err != nil {
		t.Fatalf("matrix: parse mongo uri %q: %v", uri, err)
	}
	q := u.Query()
	q.Del("replicaSet")
	q.Set("directConnection", "true")
	u.RawQuery = q.Encode()
	return u.String()
}

// createKafkaTopic provisions topic with one partition on the cluster
// controller and waits until it is cluster-visible, so the first produce
// doesn't fail with "Unknown Topic Or Partition". Mirrors
// internal/itest/helpers.go's CreateTopic.
func createKafkaTopic(t *testing.T, brokers, topic string) {
	t.Helper()
	conn, err := kafka.Dial("tcp", firstBroker(brokers))
	if err != nil {
		t.Fatalf("matrix: dial broker: %v", err)
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		t.Fatalf("matrix: find controller: %v", err)
	}
	cc, err := kafka.Dial("tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		t.Fatalf("matrix: dial controller: %v", err)
	}
	defer cc.Close()
	if err := cc.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	}); err != nil && !topicExists(readPartitions(cc, ""), topic) {
		t.Fatalf("matrix: create topic %q: %v", topic, err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if topicExists(readPartitions(conn, topic), topic) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("matrix: topic %q not visible in broker metadata within timeout", topic)
}

func readPartitions(c *kafka.Conn, topic string) []kafka.Partition {
	parts, err := c.ReadPartitions(topic)
	if err != nil {
		return nil
	}
	return parts
}

func topicExists(parts []kafka.Partition, topic string) bool {
	for _, p := range parts {
		if p.Topic == topic {
			return true
		}
	}
	return false
}

// adapterProc bundles a running adapter binary with its shutdown handle.
// All access to stderr, done and exitErr is guarded by mu, because os/exec's
// goroutine writes to stderr concurrently with our reads from a failing
// test's diagnostic helper. Without the mutex, `go test -race` flags it and
// the diagnostic message itself can race-tear under load.
type adapterProc struct {
	cmd     *exec.Cmd
	mu      sync.Mutex
	stderr  *bytes.Buffer
	done    bool  // true once cmd.Wait has returned
	exitErr error // the process's exit error; only meaningful once done
	cancel  context.CancelFunc
	doneCh  chan error
}

// buildAdapter compiles ../../cmd/adapter into a fresh temporary binary and
// returns its path. The build runs in the repo-root module (the evaluation
// module cannot reach cmd/adapter; -C is used to switch first).
func buildAdapter(ctx context.Context, t *testing.T) string {
	t.Helper()
	repoRoot := repoRootDir(t)
	bin := filepath.Join(t.TempDir(), "adapter")
	if runtime.GOOS == "windows" {
		// Windows requires the .exe suffix for exec.Command to find the
		// binary; go build with -o writes the file at the exact path given.
		bin += ".exe"
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/adapter")
	cmd.Dir = repoRoot
	var buildOut bytes.Buffer
	cmd.Stdout = &buildOut
	cmd.Stderr = &buildOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("matrix: build adapter: %v\n%s", err, buildOut.String())
	}
	return bin
}

// startAdapter runs the adapter binary against the infra's Kafka sink. Thin
// wrapper over startAdapterSink, kept because the three original matrix cells
// are all Kafka-sinked.
func startAdapter(ctx context.Context, t *testing.T, bin string, in infra, topic, cpTopic string) *adapterProc {
	t.Helper()
	return startAdapterSink(ctx, t, bin, in, map[string]string{
		"SINK_TYPE":        "kafka",
		"SINK_URL":         in.brokers,
		"SINK_TOPIC":       topic,
		"CHECKPOINT_TYPE":  "kafka",
		"CHECKPOINT_TOPIC": cpTopic,
	})
}

// startAdapterSink runs the adapter binary with the MongoDB source env wired
// to in, overlaid with sinkEnv (the sink/checkpoint half of the config), and
// registers graceful shutdown via t.Cleanup. Splitting the sink half out lets
// the sink smokes drive NATS/MQTT/HTTP through the same harness path the
// Kafka matrix cells use.
//
// By convention an empty value in the merged map means "omit this variable"
// rather than "pass it as KEY=", so an overlay can unset an inherited entry.
// (The config layer reads via os.Getenv and cannot tell "KEY=" from unset, so
// nothing depends on this today — it is here to make the overlay predictable.)
func startAdapterSink(ctx context.Context, t *testing.T, bin string, in infra, sinkEnv map[string]string) *adapterProc {
	t.Helper()
	runCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(runCtx, bin)
	env := mergeEnv(map[string]string{
		"SOURCE_TYPE":       "mongodb",
		"SOURCE_ENTITY":     "submodel",
		"SOURCE_URI":        in.mongoHostURI,
		"SOURCE_DATABASE":   basyxDB,
		"SOURCE_COLLECTION": basyxSMColl,
		"PAYLOAD_ENCODING":  "json",
		"LOG_LEVEL":         "info",
	}, sinkEnv)
	cmd.Env = flattenEnv(env)
	p := &adapterProc{
		cmd:    cmd,
		stderr: &bytes.Buffer{},
		cancel: cancel,
		doneCh: make(chan error, 1),
	}
	// Wrap stderr so writes from os/exec's goroutine are serialized against
	// stderrForDiagnostics reads from the test goroutine. bytes.Buffer is
	// not concurrency-safe on its own.
	cmd.Stderr = lockedWriter{buf: p.stderr, mu: &p.mu}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatalf("matrix: start adapter: %v", err)
	}
	t.Cleanup(p.stop)
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.done = true
		p.exitErr = err
		p.mu.Unlock()
		p.doneCh <- err
	}()
	return p
}

func (p *adapterProc) stop() {
	p.cancel()
	// A process already reaped by an earlier stop has drained doneCh; waiting
	// on it again would only sit out the timeout.
	if p.hasExited() {
		return
	}
	select {
	case <-p.doneCh:
	case <-time.After(15 * time.Second):
	}
}

// hasExited reports whether the adapter process has terminated. Safe to
// call repeatedly (unlike reading doneCh, which is one-shot), so warmup
// and per-scenario loops can re-check it on every iteration.
//
// It reads only the mu-guarded done flag, never cmd.ProcessState: os/exec
// writes ProcessState from inside Wait, before our goroutine takes mu, so
// touching it here would race with that write (caught by -race).
func (p *adapterProc) hasExited() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.done
}

// stderrSnapshot returns the captured stderr so far, guarded by mu (see
// lockedWriter). Used by waitForLogMarker as its startup barrier.
func (p *adapterProc) stderrSnapshot() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stderr.String()
}

// stderrForDiagnostics returns captured adapter stderr for failure messages,
// with the exit status appended once the process is gone — a test that fails
// because the adapter died wants both halves in one message.
func (p *adapterProc) stderrForDiagnostics() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := p.stderr.String()
	switch {
	case !p.done:
		return out
	case p.exitErr != nil:
		return out + fmt.Sprintf("\n[adapter exited: %v]", p.exitErr)
	default:
		return out + "\n[adapter exited cleanly (status 0)]"
	}
}

// lockedWriter serializes writes to the underlying bytes.Buffer through mu.
// It implements io.Writer. os/exec's internal goroutine owns the write side
// of the pipe; the test goroutine reads via stderrForDiagnostics — without
// serialization the buffer can race-tear under -race and corrupt diagnostic
// output at the moment it's most needed.
type lockedWriter struct {
	buf *bytes.Buffer
	mu  *sync.Mutex
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// repoRootDir returns the absolute path to the repository root, computed from
// the location of this source file (evaluation/matrix/) — robust against the
// test being run from an unrelated cwd.
func repoRootDir(t *testing.T) string {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("matrix: runtime.Caller failed — cannot locate repo root")
	}
	dir := filepath.Dir(thisFile) // .../evaluation/matrix
	root := filepath.Join(dir, "..", "..")
	abs, err := filepath.Abs(root)
	if err != nil {
		t.Fatalf("matrix: resolve repo root: %v", err)
	}
	return abs
}

// eventually polls fn until it returns nil or timeout elapses, failing the
// test with the last error on timeout.
func eventually(t *testing.T, timeout time.Duration, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var err error
	for {
		if err = fn(); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("matrix: condition not met within %s: %v", timeout, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// newReader builds a fresh partition-0 reader (no consumer group) starting at
// the head of the topic. Caller closes it.
func newReader(brokers, topic string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:   splitBrokers(brokers),
		Topic:     topic,
		Partition: 0,
		MinBytes:  1,
		MaxBytes:  1 << 20,
		MaxWait:   200 * time.Millisecond,
	})
}

// tryReadOneKafkaMessage reads the next message of topic's partition 0 within
// timeout, returning the error so callers can drive a retry loop.
func tryReadOneKafkaMessage(ctx context.Context, brokers, topic string, timeout time.Duration) (kafka.Message, error) {
	r := newReader(brokers, topic)
	defer r.Close()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return r.ReadMessage(ctx)
}

// findKafkaMsgByKey scans topic's partition 0 from the beginning and returns
// the first message whose key matches, failing the test after timeout.
func findKafkaMsgByKey(ctx context.Context, t *testing.T, brokers, topic, key string, timeout time.Duration) kafka.Message {
	t.Helper()
	r := newReader(brokers, topic)
	defer r.Close()
	r.SetOffset(0)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("matrix: no message with key %q on %q within %s: %v", key, topic, timeout, err)
		}
		if string(msg.Key) == key {
			return msg
		}
	}
}

// drainKafkaMessages reads every message currently on topic's partition 0
// from offset 0, returning once no further message arrives within settle.
// Used to snapshot everything delivered so far for counting-based assertions.
func drainKafkaMessages(ctx context.Context, brokers, topic string, settle time.Duration) []kafka.Message {
	r := newReader(brokers, topic)
	defer r.Close()
	r.SetOffset(0)
	var msgs []kafka.Message
	for {
		ctx, cancel := context.WithTimeout(ctx, settle)
		msg, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			return msgs
		}
		msgs = append(msgs, msg)
	}
}

// countKey counts how many drained messages carry the given Kafka key.
func countKey(msgs []kafka.Message, key string) int {
	n := 0
	for _, m := range msgs {
		if string(m.Key) == key {
			n++
		}
	}
	return n
}

// countSubmodelKeys counts every drained message belonging to one submodel:
// the bare submodel id (whole-submodel events) plus its element keys, which
// the source forms as submodelID + "/" + idShort.
//
// The "/" is load-bearing. A plain HasPrefix(smID) would also swallow the
// sibling barrier submodel (smID + "-barrier-<nanos>"), and the point of this
// helper is the opposite of tolerance: for S7 it must catch ANY event about
// the mutated submodel, including an element-granular one like
// SmeUpdated(Prop1), which an exact-match count on the bare id would miss.
//
// "ANY event" holds only because the topics here are single-partition
// (createKafkaTopic) and the readers are pinned to partition 0. Element keys
// hash differently from the bare id, so on a multi-partition topic the drain
// would miss exactly the leaked events this helper exists to catch — and the
// assertion would silently weaken instead of failing.
func countSubmodelKeys(msgs []kafka.Message, submodelID string) int {
	n := 0
	for _, m := range msgs {
		k := string(m.Key)
		if k == submodelID || strings.HasPrefix(k, submodelID+"/") {
			n++
		}
	}
	return n
}

// splitBrokers splits a comma-separated broker list into trimmed, non-empty
// addresses (kafka-go Reader wants a slice).
func splitBrokers(brokers string) []string {
	parts := strings.Split(brokers, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if b := strings.TrimSpace(p); b != "" {
			out = append(out, b)
		}
	}
	return out
}

func firstBroker(brokers string) string {
	if bs := splitBrokers(brokers); len(bs) > 0 {
		return bs[0]
	}
	return brokers
}

// decodePayload unmarshals an IDTA event payload from a Kafka message value
// into the local black-box idtaPayload mirror of internal/event.IDTAEventPayload.
func decodePayload(t *testing.T, m kafka.Message) idtaPayload {
	t.Helper()
	return decodePayloadBytes(t, m.Value)
}

// decodePayloadBytes is the transport-agnostic half of decodePayload: the
// NATS/MQTT/HTTP sinks deliver raw bytes, not kafka.Messages.
func decodePayloadBytes(t *testing.T, raw []byte) idtaPayload {
	t.Helper()
	var p idtaPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatalf("matrix: decode IDTA payload: %v\nraw: %s", err, string(raw))
	}
	return p
}

// flattenEnv turns an env map into the "KEY=VALUE" slice exec.Cmd wants,
// dropping entries with an empty value (see startAdapterSink).
func flattenEnv(env map[string]string) []string {
	out := make([]string, 0, len(env))
	for k, v := range env {
		if v == "" {
			continue
		}
		out = append(out, k+"="+v)
	}
	slices.Sort(out) // deterministic ordering keeps failure diagnostics stable
	return out
}

// idtaPayload mirrors internal/event.IDTAEventPayload's wire shape. Re-declared
// here so the evaluation module stays free of internal/* imports. JSON tags
// match idta_payload.go exactly (sourceSemanticId is camelCase, not
// sourceSemanticID). The change type travels in changeType; sourceSemanticId
// is the matched BasicEventElement's own semanticId, a Reference.
type idtaPayload struct {
	Source           map[string]any `json:"source,omitempty"`
	SourceSemanticID map[string]any `json:"sourceSemanticId,omitempty"`
	ChangeType       string         `json:"changeType,omitempty"`
	Observable       map[string]any `json:"observableReference"`
	Payload          any            `json:"payload,omitempty"`
}

// observableKeys returns the (type, value) pairs carried in the
// ObservableReference, in order.
func observableKeys(r map[string]any) []refKey {
	raw, _ := r["keys"].([]any)
	out := make([]refKey, 0, len(raw))
	for _, k := range raw {
		m, _ := k.(map[string]any)
		t, _ := m["type"].(string)
		v, _ := m["value"].(string)
		out = append(out, refKey{Type: t, Value: v})
	}
	return out
}

// refKey is the (type, value) pair of an AAS Reference Key.
type refKey struct {
	Type  string
	Value string
}

// -------- NATS helpers (bridge matrix cells) --------

// streamForSubject derives the expected NATS stream name from a subject,
// matching the logic in nats.defaultStream so helpers agree with the publisher.
func streamForSubject(subject string) string {
	return strings.ToUpper(strings.NewReplacer(".", "-").Replace(subject))
}

// tryFindNATSMessage returns the first JetStream message payload on subject,
// or an error when the stream does not exist or no message arrives within
// timeout. Non-fatal so it can drive an Eventually loop.
func tryFindNATSMessage(url, subject string, timeout time.Duration) ([]byte, error) {
	return findNATSMessageMatching(url, subject, func([]byte) bool { return true }, timeout)
}

// findNATSMessageMatching scans the JetStream stream backing subject from its
// start and returns the first message payload satisfying pred, or an error
// when nothing matches within timeout.
//
// A predicate is needed for the sink smokes, where "the first message on the
// subject" is not enough: NATS/MQTT/HTTP carry no message key to filter on
// (unlike Kafka), so warmup and seed events share the subject with the event
// under test and the consumer must be scanned past them.
func findNATSMessageMatching(url, subject string, pred func([]byte) bool, timeout time.Duration) ([]byte, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return nil, err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		remaining := time.Until(deadline)
		if remaining < 100*time.Millisecond {
			break
		}

		lookupCtx, cancel := context.WithTimeout(context.Background(), min(remaining, 5*time.Second))
		stream, err := js.StreamNameBySubject(lookupCtx, subject)
		cancel()
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}

		// A fresh OrderedConsumer per pass replays the stream from the
		// beginning, so a match published before this pass started is still
		// seen on the next one.
		consCtx, cancel := context.WithTimeout(context.Background(), time.Until(deadline))
		cons, err := js.OrderedConsumer(consCtx, stream, jetstream.OrderedConsumerConfig{
			FilterSubjects: []string{subject},
		})
		if err != nil {
			cancel()
			return nil, fmt.Errorf("ordered consumer on %q: %w", subject, err)
		}
		for time.Now().Before(deadline) {
			// A short per-fetch wait means "no more messages right now" ends
			// this pass instead of burning the whole budget on one Next.
			msg, err := cons.Next(jetstream.FetchMaxWait(min(time.Until(deadline), 2*time.Second)))
			if err != nil {
				break
			}
			if pred(msg.Data()) {
				cancel()
				return msg.Data(), nil
			}
		}
		cancel()
		time.Sleep(500 * time.Millisecond)
	}
	return nil, fmt.Errorf("no matching message on %q within %s", subject, timeout)
}

// drainNATSSubject returns every message currently on subject, in stream
// order. The NATS counterpart to drainKafkaMessages.
//
// Position in the returned slice is what makes an assertion anchorable to a
// specific write: a test snapshots len() before mutating and then inspects
// only the messages beyond that index. Scanning for "the first message
// matching a predicate" cannot do that — findNATSMessageMatching replays the
// stream from its start, so it keeps re-finding the seed and trigger traffic
// that shares the subject.
func drainNATSSubject(url, subject string) ([][]byte, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return nil, err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	stream, err := js.StreamNameBySubject(ctx, subject)
	if err != nil {
		// No stream yet means nothing was ever published on the subject — an
		// empty drain, not an error, so callers can baseline before the first
		// event exists.
		return nil, nil
	}
	cons, err := js.OrderedConsumer(ctx, stream, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
	})
	if err != nil {
		return nil, fmt.Errorf("ordered consumer on %q: %w", subject, err)
	}
	var out [][]byte
	for {
		msg, err := cons.Next(jetstream.FetchMaxWait(2 * time.Second))
		if err != nil {
			return out, nil // no further message right now: the stream is drained
		}
		out = append(out, msg.Data())
	}
}

// dumpNATSMessages renders every message currently on subject as a numbered
// list, for failure diagnostics. "No matching message" is otherwise an almost
// contentless failure: it cannot distinguish "nothing was published" from "the
// assertion is wrong about what was published". Never fails the test — a
// diagnostic helper must not mask the failure it is explaining.
func dumpNATSMessages(url, subject string) string {
	msgs, err := drainNATSSubject(url, subject)
	if err != nil {
		return fmt.Sprintf("  (drain failed: %v)", err)
	}
	if len(msgs) == 0 {
		return "  (none)"
	}
	var sb strings.Builder
	for i, m := range msgs {
		fmt.Fprintf(&sb, "  [%d] %s\n", i+1, m)
	}
	return sb.String()
}

// countNATSMessages returns the number of messages in the stream covering
// subject.  When the stream does not exist (no message has been published on
// the subject yet) the count is zero — the caller does not need to distinguish
// "0 messages" from "stream not created yet".
func countNATSMessages(url, subject string) (uint64, error) {
	nc, err := natsclient.Connect(url)
	if err != nil {
		return 0, err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := js.StreamNameBySubject(ctx, subject)
	if err != nil {
		return 0, nil
	}
	s, err := js.Stream(ctx, stream)
	if err != nil {
		return 0, nil
	}
	info, err := s.Info(ctx)
	if err != nil {
		return 0, nil
	}
	return info.State.Msgs, nil
}
