//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soofi-project/aas-stream-adapter/internal/config"
	"github.com/soofi-project/aas-stream-adapter/internal/event"
	"github.com/soofi-project/aas-stream-adapter/internal/itest"
)

// The entity tests drive the bridge's AAS and ConceptDescription pipelines
// end to end: a BasicEventElement whose observed names a shell or a
// ConceptDescription receives that entity's changes on its messageTopic, a
// BasicEventElement observing another entity receives nothing, and the
// observable perspective drops both kinds.
const (
	entitySM        = "urn:sm:bridge-entity"
	entityAAS       = "urn:aas:bridge-entity-1"
	entityAASOther  = "urn:aas:bridge-entity-other"
	entityAASProbe  = "urn:aas:bridge-entity-probe"
	entityAASFree   = "urn:aas:bridge-entity-unobserved"
	entityAASMarker = "urn:aas:bridge-entity-marker"
	entityAASObs    = "urn:aas:bridge-entity-obs"
	entityCD        = "urn:cd:bridge-entity-1"
	entityCDOther   = "urn:cd:bridge-entity-other"
	entityCDProbe   = "urn:cd:bridge-entity-probe"
	entityCDFree    = "urn:cd:bridge-entity-unobserved"
	entityCDMarker  = "urn:cd:bridge-entity-marker"
	entityCDObs     = "urn:cd:bridge-entity-obs"
	entityTopicAAS  = "bee.itest.entity.aas"
	entityTopicCD   = "bee.itest.entity.cd"
)

// entityBEE observes the entity (keyType, id) on topic.
func entityBEE(idShort, keyType, id, topic string) map[string]any {
	return map[string]any{
		"modelType": "BasicEventElement",
		"idShort":   idShort,
		"observed": map[string]any{"type": "ModelReference", "keys": []any{
			map[string]any{"type": keyType, "value": id},
		}},
		"direction":    "output",
		"state":        "on",
		"messageTopic": topic,
	}
}

// entitySubmodel holds every registration of the scenario. The probes exist
// for the warm-up only, the "Other" BEEs are the negative case, and the "Obs"
// BEEs observe the entities only the observable phase writes, so a leak
// there would reach a topic.
func entitySubmodel() map[string]any {
	const shell, cd = "AssetAdministrationShell", "ConceptDescription"
	return map[string]any{
		"modelType": "Submodel", "id": entitySM, "idShort": "EntityTest",
		"submodelElements": []any{
			entityBEE("EventAas", shell, entityAAS, entityTopicAAS),
			entityBEE("EventAasOther", shell, entityAASOther, entityTopicAAS),
			entityBEE("EventAasProbe", shell, entityAASProbe, entityTopicAAS),
			entityBEE("EventAasObs", shell, entityAASObs, entityTopicAAS),
			entityBEE("EventCd", cd, entityCD, entityTopicCD),
			entityBEE("EventCdOther", cd, entityCDOther, entityTopicCD),
			entityBEE("EventCdProbe", cd, entityCDProbe, entityTopicCD),
			entityBEE("EventCdObs", cd, entityCDObs, entityTopicCD),
		},
	}
}

func entityShell(id, idShort string, submodelRefs ...string) map[string]any {
	s := itest.GoShell(id)
	s["idShort"] = idShort
	if len(submodelRefs) > 0 {
		refs := make([]any, 0, len(submodelRefs))
		for _, sm := range submodelRefs {
			refs = append(refs, map[string]any{"type": "ModelReference", "keys": []any{
				map[string]any{"type": "Submodel", "value": sm},
			}})
		}
		s["submodels"] = refs
	}
	return s
}

func entityConceptDescription(id, idShort string) map[string]any {
	cd := itest.GoConceptDescription(id)
	cd["idShort"] = idShort
	return cd
}

// entityWant is what one backend emits for the scenario's writes, as labels
// "<change type>:<payload idShort>[+ref]" (see entityMsg.label).
type entityWant struct {
	aas []string
	cd  []string
}

// TestBridgePostgresRoutesEntityEvents runs the scenario against BaSyx Go on
// PostgreSQL.
func TestBridgePostgresRoutesEntityEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	st := itest.StartBasyxGoStack(ctx, t)
	if err := st.API.CreateSubmodel(entitySubmodel()); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, st.Primary.QueryURI)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	natsURL := itest.StartNATS(ctx, t)

	cfg := bridgePostgresConfig(st, st.ReplicaURI, natsURL, "bridge-entity-pg")
	runEntityScenario(ctx, t, st.API, natsURL, cfg,
		func() { awaitSlotExists(ctx, t, pool, bridgeSlot, 120*time.Second) },
		entityWant{
			// The PostgreSQL source reports a whole-shell update for the
			// added submodel reference.
			aas: []string{"created:s0", "updated:s1", "updated:s1+ref", "deleted"},
			cd:  []string{"created:c0", "updated:c1", "deleted"},
		})
}

// TestBridgeMongoRoutesEntityEvents runs the scenario against BaSyx Java on
// MongoDB, written through the REST API like the PostgreSQL case.
func TestBridgeMongoRoutesEntityEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	nw := itest.StartNetwork(ctx, t)
	mongoURI := itest.StartMongoNetworked(ctx, t, nw)
	api := itest.NewBasyxGoAPI(itest.StartBasyxEnvironment(ctx, t, nw))
	if err := api.CreateSubmodel(entitySubmodel()); err != nil {
		t.Fatal(err)
	}
	natsURL := itest.StartNATS(ctx, t)

	cfg := &config.Config{
		Source: config.SourceConfig{
			Type:     config.SourceMongoDB,
			Entity:   config.EntitySubmodel,
			URI:      mongoURI,
			Database: itest.BasyxDatabase,
		},
		Sink:       config.SinkConfig{Type: config.SinkNATS, URL: natsURL, Topic: "bridge-entity-mongo-default"},
		Checkpoint: config.CheckpointConfig{Type: config.SinkNATS, Topic: "bridge-entity-mongo-checkpoints"},
		Encoding:   config.EncodingJSON,
	}
	runEntityScenario(ctx, t, api, natsURL, cfg, func() {},
		entityWant{
			// The MongoDB source diffs the shell and reports the added
			// reference as SmRefAdded, which goes on the wire as an update
			// of the shell, as on PostgreSQL.
			aas: []string{"created:s0", "updated:s1", "updated:s1+ref", "deleted"},
			cd:  []string{"created:c0", "updated:c1", "deleted"},
		})
}

// runEntityScenario is the shared body. afterStart blocks until the source
// captures every later write (the PostgreSQL slot). MongoDB has no such
// signal, so both backends first write a probe entity per pipeline until its
// event arrives: only then is the change stream live.
func runEntityScenario(ctx context.Context, t *testing.T, api *itest.BasyxGoAPI, natsURL string,
	cfg *config.Config, afterStart func(), want entityWant) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	sem := event.LoadChangeTypeSemantics()
	src := func(bee string) string { return entitySM + "/" + bee }

	t.Setenv("INDEX_CHECKPOINT_PATH", filepath.Join(t.TempDir(), "index-checkpoint"))
	logs := &logCapture{}
	logger := slog.New(&captureHandler{
		inner: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}),
		store: logs,
	})

	// Phase 1: change perspective.
	stop, errCh := startBridgeLogged(ctx, t, cfg, logger)
	afterStart()

	warmUp(t, natsURL, entityTopicAAS, src("EventAasProbe"), sem, func(i int) error {
		s := entityShell(entityAASProbe, fmt.Sprintf("p%d", i))
		if api.CreateShell(s) == nil {
			return nil
		}
		return api.PutShell(entityAASProbe, s)
	})
	warmUp(t, natsURL, entityTopicCD, src("EventCdProbe"), sem, func(i int) error {
		cd := entityConceptDescription(entityCDProbe, fmt.Sprintf("p%d", i))
		if api.CreateConceptDescription(cd) == nil {
			return nil
		}
		return api.PutConceptDescription(entityCDProbe, cd)
	})

	// AAS: create, rename, add a submodel reference (the Discussion Paper's
	// "notify on new submodel added"), delete. An unobserved shell in
	// between must reach no topic.
	must(api.CreateShell(entityShell(entityAAS, "s0")))
	must(api.PutShell(entityAAS, entityShell(entityAAS, "s1")))
	must(api.PutShell(entityAAS, entityShell(entityAAS, "s1", entitySM)))
	must(api.CreateShell(entityShell(entityAASFree, "free")))
	must(api.DeleteShell(entityAAS))
	// ConceptDescription: create, rename, delete, with an unobserved one in
	// between.
	must(api.CreateConceptDescription(entityConceptDescription(entityCD, "c0")))
	must(api.PutConceptDescription(entityCD, entityConceptDescription(entityCD, "c1")))
	must(api.CreateConceptDescription(entityConceptDescription(entityCDFree, "free")))
	must(api.DeleteConceptDescription(entityCD))

	// Each pipeline publishes in source order, so the observed entity's
	// Deleted is the last event its pipeline produces for this sequence.
	aasMsgs := awaitEntityMsgs(t, natsURL, entityTopicAAS, deletedFrom(src("EventAas"), sem), 120*time.Second)
	cdMsgs := awaitEntityMsgs(t, natsURL, entityTopicCD, deletedFrom(src("EventCd"), sem), 120*time.Second)

	checkEntityMsgs(t, "AAS", aasMsgs, src("EventAas"), src("EventAasOther"), src("EventAasProbe"),
		"AssetAdministrationShell", entityAAS, entityAASProbe, want.aas, sem)
	checkEntityMsgs(t, "ConceptDescription", cdMsgs, src("EventCd"), src("EventCdOther"), src("EventCdProbe"),
		"ConceptDescription", entityCD, entityCDProbe, want.cd, sem)

	// The unobserved entities fall through to no destination, not to the
	// bridge's default subject. Its stream exists from startup, so an error
	// is a failure.
	nDefault, err := streamMessageCount(natsURL, cfg.Sink.Topic)
	must(err)
	if nDefault != 0 {
		t.Errorf("default subject carries %d messages, want 0", nDefault)
	}
	awaitBridgeStop(t, stop, errCh)

	// Phase 2: observable perspective, resumed from phase 1's checkpoints.
	// AAS and ConceptDescription events are dropped. The drop of a marker
	// entity, written last, proves each pipeline has processed everything
	// before it, so no topic's message count, the default subject's
	// included, may have moved. The written entities are observed (EventAasObs,
	// EventCdObs) but untouched in phase 1, so a replay of phase 1 stays out
	// of their drop counts.
	nAAS, err := streamMessageCount(natsURL, entityTopicAAS)
	must(err)
	nCD, err := streamMessageCount(natsURL, entityTopicCD)
	must(err)
	obsCfg := *cfg
	obsCfg.Perspective = config.PerspectiveObservable
	stop, errCh = startBridgeLogged(ctx, t, &obsCfg, logger)

	must(api.CreateShell(entityShell(entityAASObs, "o0")))
	must(api.PutShell(entityAASObs, entityShell(entityAASObs, "o1")))
	must(api.DeleteShell(entityAASObs))
	must(api.CreateShell(entityShell(entityAASMarker, "marker")))
	must(api.CreateConceptDescription(entityConceptDescription(entityCDObs, "o0")))
	must(api.PutConceptDescription(entityCDObs, entityConceptDescription(entityCDObs, "o1")))
	must(api.DeleteConceptDescription(entityCDObs))
	must(api.CreateConceptDescription(entityConceptDescription(entityCDMarker, "marker")))

	const aasDrop, cdDrop = "dropping AAS event under observable perspective", "dropping ConceptDescription event under observable perspective"
	logs.await(t, aasDrop, "aas_id", entityAASMarker, 120*time.Second)
	logs.await(t, cdDrop, "cd_id", entityCDMarker, 120*time.Second)
	if n := logs.count(aasDrop, "aas_id", entityAASObs); n != 3 {
		t.Errorf("observable phase dropped %d events of %s, want its 3", n, entityAASObs)
	}
	if n := logs.count(cdDrop, "cd_id", entityCDObs); n != 3 {
		t.Errorf("observable phase dropped %d events of %s, want its 3", n, entityCDObs)
	}
	for _, c := range []struct {
		name, subject string
		want          uint64
	}{
		{"AAS topic", entityTopicAAS, nAAS},
		{"ConceptDescription topic", entityTopicCD, nCD},
		{"default subject", cfg.Sink.Topic, nDefault},
	} {
		if n, err := streamMessageCount(natsURL, c.subject); err != nil || n != c.want {
			t.Errorf("%s: %d messages (err %v), want %d as after the change phase", c.name, n, err, c.want)
		}
	}
	awaitBridgeStop(t, stop, errCh)
}

// checkEntityMsgs checks one topic after the change phase: the observing
// BEE's events in source order, with typed references; nothing from the BEE
// observing another entity; probe events name the probe entity.
func checkEntityMsgs(t *testing.T, kind string, msgs []entityMsg, bee, other, probe, keyType, id, probeID string,
	want []string, sem event.ChangeTypeSemantics) {
	t.Helper()
	var got []string
	for _, m := range msgs {
		switch m.sourceID {
		case bee:
			got = append(got, m.label(sem))
			if !m.observes(keyType, id) {
				t.Errorf("%s event %s: observableReference = %v, want ModelReference [%s %s]", kind, m.label(sem), m.observable, keyType, id)
			}
			if !m.sourceIsBEE() {
				t.Errorf("%s event %s: source = %v, want ModelReference [Submodel …, BasicEventElement …]", kind, m.label(sem), m.source)
			}
		case other:
			t.Errorf("%s: the BEE observing another entity received %s", kind, m.label(sem))
		case probe:
			if !m.observes(keyType, probeID) || !m.sourceIsBEE() {
				t.Errorf("%s probe event %s: observableReference = %v, source = %v, want the probe entity %s", kind, m.label(sem), m.observable, m.source, probeID)
			}
		default:
			t.Errorf("%s: event from unexpected source %q", kind, m.sourceID)
		}
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("%s events = %v, want %v", kind, got, want)
	}
}

// warmUp writes with write(i) until an event from probeSource arrives on
// topic.
func warmUp(t *testing.T, url, topic, probeSource string, sem event.ChangeTypeSemantics, write func(i int) error) {
	t.Helper()
	i := 0
	itest.Eventually(t, 120*time.Second, func() error {
		i++
		if err := write(i); err != nil {
			return err
		}
		raws, _ := tryCollectNATSMessages(url, topic, 1000, time.Second)
		for _, raw := range raws {
			if m, err := decodeEntityMsg(raw); err == nil && m.sourceID == probeSource {
				return nil
			}
		}
		return fmt.Errorf("no probe event on %q yet", topic)
	})
}

// entityMsg is one decoded event of the entity topics.
type entityMsg struct {
	source, observable map[string]any
	sourceID           string
	changeType         string
	payloadIDShort     string
	payloadSubmodels   int
}

func decodeEntityMsg(raw []byte) (entityMsg, error) {
	var p struct {
		Source              map[string]any `json:"source"`
		ChangeType          string         `json:"changeType"`
		ObservableReference map[string]any `json:"observableReference"`
		Payload             struct {
			IDShort   string `json:"idShort"`
			Submodels []any  `json:"submodels"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return entityMsg{}, fmt.Errorf("decode %s: %w", raw, err)
	}
	return entityMsg{
		source:           p.Source,
		observable:       p.ObservableReference,
		sourceID:         event.ObservableReferenceID(p.Source),
		changeType:       p.ChangeType,
		payloadIDShort:   p.Payload.IDShort,
		payloadSubmodels: len(p.Payload.Submodels),
	}, nil
}

// label is "<created|updated|deleted>[:<payload idShort>][+ref]", where +ref
// marks a payload carrying submodel references.
func (m entityMsg) label(sem event.ChangeTypeSemantics) string {
	var l string
	switch m.changeType {
	case sem.Created:
		l = "created"
	case sem.Updated:
		l = "updated"
	case sem.Deleted:
		l = "deleted"
	default:
		l = "unknown(" + m.changeType + ")"
	}
	if m.payloadIDShort != "" {
		l += ":" + m.payloadIDShort
	}
	if m.payloadSubmodels > 0 {
		l += "+ref"
	}
	return l
}

// typedKeys returns ref's type and its keys as (type, value) pairs.
func typedKeys(ref map[string]any) (string, [][2]string) {
	refType, _ := ref["type"].(string)
	raw, _ := ref["keys"].([]any)
	keys := make([][2]string, 0, len(raw))
	for _, k := range raw {
		km, _ := k.(map[string]any)
		kt, _ := km["type"].(string)
		kv, _ := km["value"].(string)
		keys = append(keys, [2]string{kt, kv})
	}
	return refType, keys
}

func (m entityMsg) observes(keyType, id string) bool {
	refType, keys := typedKeys(m.observable)
	return refType == "ModelReference" && len(keys) == 1 && keys[0] == [2]string{keyType, id}
}

func (m entityMsg) sourceIsBEE() bool {
	refType, keys := typedKeys(m.source)
	return refType == "ModelReference" && len(keys) == 2 &&
		keys[0] == [2]string{"Submodel", entitySM} && keys[1][0] == "BasicEventElement"
}

// deletedFrom is done once bee has published a Deleted.
func deletedFrom(bee string, sem event.ChangeTypeSemantics) func([]entityMsg) bool {
	return func(ms []entityMsg) bool {
		for _, m := range ms {
			if m.sourceID == bee && m.changeType == sem.Deleted {
				return true
			}
		}
		return false
	}
}

// awaitEntityMsgs reads the whole topic until done holds or timeout passes.
func awaitEntityMsgs(t *testing.T, url, subject string, done func([]entityMsg) bool, timeout time.Duration) []entityMsg {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		raws, _ := tryCollectNATSMessages(url, subject, 1000, time.Second)
		ms := make([]entityMsg, 0, len(raws))
		for _, raw := range raws {
			m, err := decodeEntityMsg(raw)
			if err != nil {
				t.Fatal(err)
			}
			ms = append(ms, m)
		}
		if done(ms) {
			return ms
		}
		if time.Now().After(deadline) {
			labels := make([]string, 0, len(ms))
			for _, m := range ms {
				labels = append(labels, m.sourceID+"="+m.changeType)
			}
			t.Fatalf("timed out on %q, have %v", subject, labels)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// logCapture records every log record's message and attributes, so a test
// can wait for what the bridge logs.
type logCapture struct {
	mu   sync.Mutex
	recs []capturedRecord
}

type capturedRecord struct {
	msg   string
	attrs map[string]string
}

// count returns how many records contain msg and carry key=value.
func (c *logCapture) count(msg, key, value string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, r := range c.recs {
		if strings.Contains(r.msg, msg) && r.attrs[key] == value {
			n++
		}
	}
	return n
}

func (c *logCapture) await(t *testing.T, msg, key, value string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for c.count(msg, key, value) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no log %q with %s=%s within %s", msg, key, value, timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// captureHandler forwards to inner and records into store. Groups are
// flattened: the test matches on attribute keys only.
type captureHandler struct {
	inner slog.Handler
	store *logCapture
	attrs []slog.Attr
}

func (h *captureHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.inner.Enabled(ctx, l)
}

func (h *captureHandler) Handle(ctx context.Context, r slog.Record) error {
	rec := capturedRecord{msg: r.Message, attrs: map[string]string{}}
	for _, a := range h.attrs {
		rec.attrs[a.Key] = a.Value.String()
	}
	r.Attrs(func(a slog.Attr) bool {
		rec.attrs[a.Key] = a.Value.String()
		return true
	})
	h.store.mu.Lock()
	h.store.recs = append(h.store.recs, rec)
	h.store.mu.Unlock()
	return h.inner.Handle(ctx, r)
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &captureHandler{inner: h.inner.WithAttrs(attrs), store: h.store, attrs: append(append([]slog.Attr{}, h.attrs...), attrs...)}
}

func (h *captureHandler) WithGroup(name string) slog.Handler {
	return &captureHandler{inner: h.inner.WithGroup(name), store: h.store, attrs: h.attrs}
}
