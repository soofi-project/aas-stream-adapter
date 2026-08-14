//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/soofi-project/aas-stream-adapter/internal/apply/basyx"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
	"github.com/soofi-project/aas-stream-adapter/internal/mirror"
	"github.com/soofi-project/aas-stream-adapter/internal/sink/kafka"
	kafkasource "github.com/soofi-project/aas-stream-adapter/internal/source/kafka"
	"github.com/soofi-project/aas-stream-adapter/internal/source/mongo/aas"
)

// ---------------------------------------------------------------------------
// BaSyx container helpers (custom database name)
// ---------------------------------------------------------------------------

// startBasyxWithDB boots a BaSyx aas-environment container on nw backed by the
// shared MongoDB (InternalMongoURI) but writing to dbName instead of the default
// BasyxDatabase, so two BaSyx instances can share one MongoDB server.
func startBasyxWithDB(ctx context.Context, t *testing.T, nw *testcontainers.DockerNetwork, dbName string) string {
	t.Helper()

	container, err := testcontainers.Run(ctx, itest.BasyxImage,
		testcontainers.WithExposedPorts("8081/tcp"),
		network.WithNetwork([]string{"basyx-" + dbName}, nw),
		testcontainers.WithEnv(map[string]string{
			"BASYX_BACKEND":                "MongoDB",
			"SPRING_DATA_MONGODB_URI":      itest.InternalMongoURI,
			"SPRING_DATA_MONGODB_DATABASE": dbName,
		}),
		testcontainers.WithWaitStrategy(
			wait.ForHTTP("/shells").
				WithPort("8081/tcp").
				WithStatusCodeMatcher(func(status int) bool { return status == http.StatusOK }).
				WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start basyx (%s): %v", dbName, err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate basyx (%s): %v", dbName, err)
		}
	})

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatalf("basyx (%s) host: %v", dbName, err)
	}
	port, err := container.MappedPort(ctx, "8081/tcp")
	if err != nil {
		t.Fatalf("basyx (%s) mapped port: %v", dbName, err)
	}
	return fmt.Sprintf("http://%s:%s", host, port.Port())
}

// basyxRoundTripDo performs a JSON HTTP request to a BaSyx REST endpoint.
func basyxRoundTripDo(method, url string, body []byte) (int, string, error) {
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	c := &http.Client{Timeout: 10 * time.Second}
	defer c.CloseIdleConnections()
	resp, err := c.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(respBody), nil
}

// basyxRoundTripCreatePOST creates an entity via POST with idempotent fallback.
func basyxRoundTripCreatePOST(baseURL, restPath, id string, bodyJSON []byte) error {
	status, respBody, err := basyxRoundTripDo(http.MethodPost, baseURL+restPath, bodyJSON)
	if err != nil {
		return err
	}
	if status == http.StatusCreated || status == http.StatusOK {
		return nil
	}
	if status == http.StatusConflict {
		encID := base64.URLEncoding.EncodeToString([]byte(id))
		putStatus, _, putErr := basyxRoundTripDo(http.MethodPut, baseURL+restPath+"/"+encID, bodyJSON)
		if putErr != nil {
			return putErr
		}
		if putStatus >= 200 && putStatus < 300 {
			return nil
		}
		return fmt.Errorf("basyx PUT %s/%s: status %d", restPath, encID, putStatus)
	}
	return fmt.Errorf("basyx POST %s: status %d: %s", restPath, status, respBody)
}

// basyxRoundTripExists GETs the id-addressed resource; true means it exists.
func basyxRoundTripExists(baseURL, restPath, id string) (bool, error) {
	encID := base64.URLEncoding.EncodeToString([]byte(id))
	status, _, err := basyxRoundTripDo(http.MethodGet, baseURL+restPath+"/"+encID, nil)
	if err != nil {
		return false, err
	}
	return status == http.StatusOK, nil
}

// basyxRoundTripGetShell returns the AAS shell body via the id-addressed path.
func basyxRoundTripGetShell(baseURL, id string) ([]byte, error) {
	encID := base64.URLEncoding.EncodeToString([]byte(id))
	status, body, err := basyxRoundTripDo(http.MethodGet, baseURL+"/shells/"+encID, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("GET shell %s: status %d", id, status)
	}
	return []byte(body), nil
}

// basyxRoundTripUpdateShell PUTs a replacement shell body.
func basyxRoundTripUpdateShell(baseURL, id string, bodyJSON []byte) error {
	encID := base64.URLEncoding.EncodeToString([]byte(id))
	status, respBody, err := basyxRoundTripDo(http.MethodPut, baseURL+"/shells/"+encID, bodyJSON)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return fmt.Errorf("PUT shell %s: status %d: %s", id, status, respBody)
}

// basyxRoundTripDeleteShell DELETEs the id-addressed shell.
func basyxRoundTripDeleteShell(baseURL, id string) error {
	encID := base64.URLEncoding.EncodeToString([]byte(id))
	status, respBody, err := basyxRoundTripDo(http.MethodDelete, baseURL+"/shells/"+encID, nil)
	if err != nil {
		return err
	}
	if status == http.StatusOK || status == http.StatusNoContent || status == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("DELETE shell %s: status %d: %s", id, status, respBody)
}

// ---------------------------------------------------------------------------
// Shell JSON builders
// ---------------------------------------------------------------------------

// roundTripShellBody builds a minimal AAS shell JSON body with id/idShort.
func roundTripShellBody(id, idShort string) string {
	return fmt.Sprintf(`{
		"modelType": "AssetAdministrationShell",
		"id": %q,
		"idShort": %q,
		"assetInformation": {
			"assetKind": "Instance",
			"globalAssetId": "https://example.com/asset/roundtrip"
		},
		"submodels": []
	}`, id, idShort)
}

// ---------------------------------------------------------------------------
// Pipeline helpers
// ---------------------------------------------------------------------------

// closableSource is a SourceAdapter whose resources can be released. All
// concrete Mongo source adapters satisfy it (duplicated from cmd/adapter
// because it is defined in an integration-test-only file, not a shared
// package).
type closableSource interface {
	mirror.SourceAdapter
	io.Closer
}

// outPipeline is the OUT path: MongoDB source → Kafka publisher.
type outPipeline struct {
	source closableSource
	pub    *kafka.Publisher
	store  *kafka.CheckpointStore
	cancel context.CancelFunc
	errCh  chan error
}

// startOutPipeline boots the OUT pipeline: MongoDB AAS source → Kafka event
// topic, with checkpoint store on cpTopic.
func startOutPipeline(ctx context.Context, t *testing.T, mongoURI, dbName, brokers, eventTopic, cpTopic string) *outPipeline {
	t.Helper()

	source, err := aas.New(ctx, aas.Config{
		URI:            mongoURI,
		DatabaseName:   dbName,
		CollectionName: itest.BasyxAASCollection,
	})
	if err != nil {
		t.Fatalf("out aas.New: %v", err)
	}

	pub, err := kafka.New(kafka.Config{URL: brokers, Topic: eventTopic})
	if err != nil {
		t.Fatalf("out kafka.New: %v", err)
	}
	store, err := kafka.NewCheckpointStore(kafka.CheckpointConfig{
		URL:    brokers,
		Topic:  cpTopic,
		Source: source.Name(),
	})
	if err != nil {
		t.Fatalf("out NewCheckpointStore: %v", err)
	}
	if err := store.EnsureTopic(ctx); err != nil {
		t.Fatalf("out EnsureTopic: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	p := &outPipeline{source: source, pub: pub, store: store, cancel: cancel, errCh: make(chan error, 1)}
	go func() { p.errCh <- mirror.Run(runCtx, source, mirror.PassthroughRouter{}, pub, store, nil) }()
	t.Cleanup(p.stop)
	return p
}

func (p *outPipeline) stop() {
	p.cancel()
	select {
	case <-p.errCh:
	case <-time.After(15 * time.Second):
	}
	p.pub.Close()
	p.store.Close()
	p.source.Close()
}

// inPipeline is the IN path: Kafka consumer → BaSyx applier.
type inPipeline struct {
	source  *kafkasource.Consumer
	applier *basyx.Applier
	store   *kafka.CheckpointStore
	cancel  context.CancelFunc
	errCh   chan error
}

// startInPipeline boots the IN pipeline: Kafka event topic → BaSyx apply
// client against targetURL, with checkpoint store on cpTopic.
func startInPipeline(ctx context.Context, t *testing.T, brokers, eventTopic, cpTopic, targetURL string) *inPipeline {
	t.Helper()

	source, err := kafkasource.New(kafkasource.Config{
		URL:   brokers,
		Topic: eventTopic,
	})
	if err != nil {
		t.Fatalf("in kafkasource.New: %v", err)
	}

	applier, err := basyx.New(basyx.Config{
		BaseURL:             targetURL,
		Timeout:             10 * time.Second,
		MaxAttempts:         3,
		DisableSuppressNoop: true,
		Logger:              slog.Default(),
	})
	if err != nil {
		t.Fatalf("in basyx.New: %v", err)
	}

	store, err := kafka.NewCheckpointStore(kafka.CheckpointConfig{
		URL:    brokers,
		Topic:  cpTopic,
		Source: source.Name(),
	})
	if err != nil {
		t.Fatalf("in NewCheckpointStore: %v", err)
	}
	if err := store.EnsureTopic(ctx); err != nil {
		t.Fatalf("in EnsureTopic: %v", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	p := &inPipeline{source: source, applier: applier, store: store, cancel: cancel, errCh: make(chan error, 1)}
	go func() { p.errCh <- mirror.Run(runCtx, source, mirror.PassthroughRouter{}, applier, store, nil) }()
	t.Cleanup(p.stop)
	return p
}

func (p *inPipeline) stop() {
	p.cancel()
	select {
	case <-p.errCh:
	case <-time.After(15 * time.Second):
	}
	p.applier.Close()
	p.store.Close()
	p.source.Close()
}

// ---------------------------------------------------------------------------
// Round-trip warmup
// ---------------------------------------------------------------------------

// warmupRoundTrip creates one shell in source and waits for it to flow
// through both pipelines, proving end-to-end readiness. It fatally fails the
// test if either pipeline dies during warmup.
func warmupRoundTrip(ctx context.Context, t *testing.T, sourceURL, targetURL, brokers, eventTopic string, out *outPipeline, in *inPipeline) {
	t.Helper()

	warmupID := fmt.Sprintf("https://example.com/aas/rt-warmup-%d", time.Now().UnixNano())

	if err := basyxRoundTripCreatePOST(sourceURL, "/shells", warmupID,
		[]byte(roundTripShellBody(warmupID, "Warmup"))); err != nil {
		t.Fatalf("warmup create: %v", err)
	}

	itest.Eventually(t, 60*time.Second, func() error {
		select {
		case err := <-out.errCh:
			return fmt.Errorf("out pipeline exited during warmup: %v", err)
		default:
		}
		_, err := itest.TryReadOneKafkaMessage(brokers, eventTopic, 2*time.Second)
		return err
	})
	t.Log("OUT pipeline (MongoDB→Kafka) is live")

	itest.Eventually(t, 120*time.Second, func() error {
		select {
		case err := <-in.errCh:
			return fmt.Errorf("in pipeline exited during warmup: %v", err)
		default:
		}
		ok, err := basyxRoundTripExists(targetURL, "/shells", warmupID)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("warmup shell %s not yet in target", warmupID)
		}
		return nil
	})
	t.Log("IN pipeline (Kafka→BaSyx) is live; round-trip ready")
}

// ---------------------------------------------------------------------------
// Round-trip test: CREATE → UPDATE → DELETE
// ---------------------------------------------------------------------------

// TestRoundtripCreateUpdateDelete proves the full round-trip: an entity created
// in the source BaSyx instance flows through the OUT adapter → Kafka → IN
// mirror → target BaSyx instance. It then verifies UPDATE and DELETE are also
// mirrored.
//
// Architecture:
//
//	source BaSyx → MongoDB → OUT adapter → Kafka → IN mirror → target BaSyx
//
// Source and target BaSyx share one MongoDB server but use separate databases.
func TestRoundtripCreateUpdateDelete(t *testing.T) {
	ctx := context.Background()
	nw := itest.StartNetwork(ctx, t)
	mongoURI := itest.StartMongoNetworked(ctx, t, nw)
	brokers := itest.StartKafka(ctx, t)

	sourceDB := "aas-rt-source"
	targetDB := "aas-rt-target"
	sourceURL := startBasyxWithDB(ctx, t, nw, sourceDB)
	targetURL := startBasyxWithDB(ctx, t, nw, targetDB)

	const (
		eventTopic = "rt-events"
		outCPTopic = "rt-cp-out"
		inCPTopic  = "rt-cp-in"
	)
	itest.CreateTopic(t, brokers, eventTopic, 1)

	out := startOutPipeline(ctx, t, mongoURI, sourceDB, brokers, eventTopic, outCPTopic)
	in := startInPipeline(ctx, t, brokers, eventTopic, inCPTopic, targetURL)

	warmupRoundTrip(ctx, t, sourceURL, targetURL, brokers, eventTopic, out, in)

	// -----------------------------------------------------------------------
	// CREATE
	// -----------------------------------------------------------------------
	shellID := "https://example.com/aas/rt-shell-1"
	initialShort := "RoundTripShell"
	if err := basyxRoundTripCreatePOST(sourceURL, "/shells", shellID,
		[]byte(roundTripShellBody(shellID, initialShort))); err != nil {
		t.Fatalf("create shell in source: %v", err)
	}

	itest.Eventually(t, 60*time.Second, func() error {
		select {
		case err := <-out.errCh:
			return fmt.Errorf("out pipeline exited: %v", err)
		case err := <-in.errCh:
			return fmt.Errorf("in pipeline exited: %v", err)
		default:
		}
		ok, err := basyxRoundTripExists(targetURL, "/shells", shellID)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("shell %s not yet in target", shellID)
		}
		return nil
	})
	t.Log("CREATE round-trip OK")

	// Verify the shell body round-tripped: idShort, modelType, and no
	// MongoDB/Spring metadata leaked.
	gotBody, err := basyxRoundTripGetShell(targetURL, shellID)
	if err != nil {
		t.Fatalf("get shell from target: %v", err)
	}
	var gotShell map[string]any
	if err := json.Unmarshal(gotBody, &gotShell); err != nil {
		t.Fatalf("decode shell from target: %v", err)
	}
	if idShort, ok := gotShell["idShort"].(string); !ok || idShort != initialShort {
		t.Errorf("target shell idShort = %q, want %q", idShort, initialShort)
	}
	if mt, ok := gotShell["modelType"].(string); !ok || mt != "AssetAdministrationShell" {
		t.Errorf("target shell modelType = %q, want AssetAdministrationShell", mt)
	}
	if _, leaked := gotShell["_id"]; leaked {
		t.Error("target shell leaked MongoDB _id")
	}
	if _, leaked := gotShell["_class"]; leaked {
		t.Error("target shell leaked Spring _class")
	}

	// -----------------------------------------------------------------------
	// UPDATE
	// -----------------------------------------------------------------------
	updatedShort := "RoundTripShell-Updated"
	if err := basyxRoundTripUpdateShell(sourceURL, shellID,
		[]byte(roundTripShellBody(shellID, updatedShort))); err != nil {
		t.Fatalf("update shell in source: %v", err)
	}

	itest.Eventually(t, 60*time.Second, func() error {
		gotBody, err := basyxRoundTripGetShell(targetURL, shellID)
		if err != nil {
			return err
		}
		var got map[string]any
		if err := json.Unmarshal(gotBody, &got); err != nil {
			return err
		}
		if idShort, _ := got["idShort"].(string); idShort != updatedShort {
			return fmt.Errorf("target shell idShort = %q, want %q", idShort, updatedShort)
		}
		return nil
	})
	t.Log("UPDATE round-trip OK")

	// -----------------------------------------------------------------------
	// DELETE
	// -----------------------------------------------------------------------
	if err := basyxRoundTripDeleteShell(sourceURL, shellID); err != nil {
		t.Fatalf("delete shell in source: %v", err)
	}

	itest.Eventually(t, 60*time.Second, func() error {
		ok, err := basyxRoundTripExists(targetURL, "/shells", shellID)
		if err != nil {
			return err
		}
		if ok {
			return fmt.Errorf("shell %s still present in target after delete", shellID)
		}
		return nil
	})
	t.Log("DELETE round-trip OK")
}

// ---------------------------------------------------------------------------
// Evaluation harness: throughput, latency, ordering
// ---------------------------------------------------------------------------

// measurement records the creation and arrival observations of one entity.
// seq is the creation sequence number (0-indexed); arrivalIdx is the order
// in which the shell was first observed in the target (0 = first to arrive).
type measurement struct {
	id         string
	createdAt  time.Time
	arrivedAt  time.Time
	seq        int
	arrivalIdx int // -1 if never arrived
}

// TestRoundtripEvaluationHarness measures end-to-end throughput, latency
// distribution, and ordering correctness across N sequential creates followed
// by the round-trip through OUT → Kafka → IN → target. Results are logged so
// they can be extracted for the paper.
func TestRoundtripEvaluationHarness(t *testing.T) {
	ctx := context.Background()
	nw := itest.StartNetwork(ctx, t)
	mongoURI := itest.StartMongoNetworked(ctx, t, nw)
	brokers := itest.StartKafka(ctx, t)

	sourceDB := "aas-eval-source"
	targetDB := "aas-eval-target"
	sourceURL := startBasyxWithDB(ctx, t, nw, sourceDB)
	targetURL := startBasyxWithDB(ctx, t, nw, targetDB)

	const (
		eventTopic = "eval-events"
		outCPTopic = "eval-cp-out"
		inCPTopic  = "eval-cp-in"
		numShells  = 20
	)
	itest.CreateTopic(t, brokers, eventTopic, 1)

	out := startOutPipeline(ctx, t, mongoURI, sourceDB, brokers, eventTopic, outCPTopic)
	in := startInPipeline(ctx, t, brokers, eventTopic, inCPTopic, targetURL)

	warmupRoundTrip(ctx, t, sourceURL, targetURL, brokers, eventTopic, out, in)

	// Create N shells sequentially, recording creation timestamps.
	measurements := make([]measurement, numShells)
	for i := range numShells {
		id := fmt.Sprintf("https://example.com/aas/eval-shell-%d", i)
		body := roundTripShellBody(id, fmt.Sprintf("EvalShell-%d", i))
		if err := basyxRoundTripCreatePOST(sourceURL, "/shells", id, []byte(body)); err != nil {
			t.Fatalf("create shell %d: %v", i, err)
		}
		measurements[i] = measurement{
			id:         id,
			createdAt:  time.Now(),
			seq:        i,
			arrivalIdx: -1,
		}
	}

	// Poll for all shells concurrently using goroutines to detect arrival
	// order. Each goroutine signals on a shared channel when its shell is
	// found; the main goroutine reads the channel to assign arrival indices.
	type arrivalEvent struct {
		idx int
	}
	arrivalCh := make(chan arrivalEvent, numShells)
	var wg sync.WaitGroup
	pipeDead := make(chan struct{})

	for i := range measurements {
		wg.Add(1)
		go func(m *measurement) {
			defer wg.Done()
			deadline := time.Now().Add(120 * time.Second)
			for time.Now().Before(deadline) {
				ok, err := basyxRoundTripExists(targetURL, "/shells", m.id)
				if err == nil && ok {
					m.arrivedAt = time.Now()
					arrivalCh <- arrivalEvent{idx: m.seq}
					return
				}
				select {
				case err := <-out.errCh:
					t.Logf("out pipeline died while waiting for shell %s: %v", m.id, err)
					close(pipeDead)
					return
				case err := <-in.errCh:
					t.Logf("in pipeline died while waiting for shell %s: %v", m.id, err)
					close(pipeDead)
					return
				default:
				}
				time.Sleep(100 * time.Millisecond)
			}
			t.Logf("shell %s never arrived — excluding from latency results", m.id)
		}(&measurements[i])
	}

	go func() {
		wg.Wait()
		close(arrivalCh)
	}()

	arrivalCount := 0
	for ev := range arrivalCh {
		measurements[ev.idx].arrivalIdx = arrivalCount
		arrivalCount++
	}

	select {
	case <-pipeDead:
		t.Fatal("pipeline died during evaluation harness — aborting")
	default:
	}

	// Collect successfully arrived shells.
	var arrived []measurement
	var lastArrivedAt time.Time
	for _, m := range measurements {
		if m.arrivalIdx >= 0 {
			arrived = append(arrived, m)
			if m.arrivedAt.After(lastArrivedAt) {
				lastArrivedAt = m.arrivedAt
			}
		}
	}

	if len(arrived) == 0 {
		t.Fatal("no shells arrived in target — cannot compute evaluation metrics")
	}

	// Compute latencies.
	var maxDelay time.Duration
	var totalDelay time.Duration
	var latencies []time.Duration

	for _, m := range arrived {
		delay := m.arrivedAt.Sub(m.createdAt)
		if delay < 0 {
			delay = 0
		}
		latencies = append(latencies, delay)
		totalDelay += delay
		if delay > maxDelay {
			maxDelay = delay
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencies[len(latencies)*50/100]
	p95 := latencies[len(latencies)*95/100]
	p99 := latencies[len(latencies)*99/100]

	// Throughput: shells created divided by time from first create to last arrival.
	firstCreated := measurements[0].createdAt
	elapsed := lastArrivedAt.Sub(firstCreated)
	throughput := float64(len(arrived)) / elapsed.Seconds()

	// Ordering: shells must arrive in Kafka-partition order (by seq), so
	// arrivalIdx must equal seq (when all arrive). With partial arrival the
	// correct invariant is that arrivalIdx is monotonic with seq.
	var outOfOrder int
	for _, m := range arrived {
		if m.arrivalIdx != m.seq {
			outOfOrder++
		}
	}

	t.Log("--- Evaluation Harness Results ---")
	t.Logf("Shells created: %d", numShells)
	t.Logf("Shells arrived: %d", len(arrived))
	t.Logf("Total time (first create→last arrive): %v", elapsed)
	t.Logf("Throughput: %.2f shells/s", throughput)
	t.Logf("Latency P50: %v", p50)
	t.Logf("Latency P95: %v", p95)
	t.Logf("Latency P99: %v", p99)
	t.Logf("Max latency: %v", maxDelay)
	t.Logf("Total latency sum: %v", totalDelay)
	t.Logf("Out-of-order arrivals: %d", outOfOrder)
	if outOfOrder > 0 {
		t.Errorf("detected %d out-of-order arrivals — Kafka partition ordering broken", outOfOrder)
	}

	// Dump raw latencies for external plotting.
	var b strings.Builder
	b.WriteString("latency_ms=")
	for i, d := range latencies {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(fmt.Sprintf("%.0f", d.Seconds()*1000))
	}
	t.Log(b.String())
}
