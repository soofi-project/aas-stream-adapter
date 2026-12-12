package ordering

import (
	"encoding/base64"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Transport names the broker the two arms publish over. Both arms use the same
// broker within a run — the comparison must not turn on transport choice — but
// the run is repeated once per transport, because the timing of a publish is
// exactly what is under test and Kafka and MQTT do not have the same one.
type Transport string

const (
	TransportKafka Transport = "kafka"
	TransportMQTT  Transport = "mqtt"
	// TransportNATS carries the adapter alone: BaSyx Java ships no NATS
	// publisher, so a NATS run has no in-band arm (see Config.Arms).
	TransportNATS Transport = "nats"
)

// ParseTransport maps a configuration string onto a Transport.
func ParseTransport(s string) (Transport, error) {
	switch Transport(strings.ToLower(strings.TrimSpace(s))) {
	case TransportKafka:
		return TransportKafka, nil
	case TransportMQTT:
		return TransportMQTT, nil
	case TransportNATS:
		return TransportNATS, nil
	default:
		return "", fmt.Errorf("ordering: unknown transport %q (want %q, %q or %q)", s, TransportKafka, TransportMQTT, TransportNATS)
	}
}

// Backend names the database the ground truth is read from, which also decides
// how many arms the run has.
//
// It is not a free choice: BaSyx Java (MongoDB) ships an in-request publisher to
// compare against and BaSyx Go (PostgreSQL) ships none, which is the same reason
// the write-path evaluation has no C1 on PostgreSQL. A PostgreSQL run therefore
// measures the adapter against the ground truth alone.
type Backend string

const (
	BackendMongo    Backend = "mongodb"
	BackendPostgres Backend = "postgresql"
)

// Arms lists the publishers a run on this backend scores.
func (b Backend) Arms() []Arm {
	if b == BackendPostgres {
		return []Arm{ArmAdapter}
	}
	return []Arm{ArmBasyx, ArmAdapter}
}

// DefaultGateOps is how many writes the single-session sanity gate issues
// before the sweep is allowed to run.
//
// It is 1000 because 100 was demonstrably too few. The defects that motivated
// the addressing checks occur at a rate around half a percent; at p=0.005 a
// 100-write gate misses them about 61 % of the time, and it did — five gate
// runs in a row passed while the defect was present, and the harness was
// believed clean on that evidence. A 1000-write gate misses the same rate under
// 1 % of the time. That is the whole justification for the number, and it is
// written down here because a gate is the first thing anyone shortens when a
// run feels slow: shortening it below ~1000 does not make the gate faster, it
// makes it decorative.
//
// ORDERING_GATE_OPS still overrides it for bring-up runs, where the point is to
// find out whether anything arrives at all.
const DefaultGateOps = 1000

// DefaultElementPath is the idShort of the probe Property the harness writes
// to. A dedicated element rather than one of the dataset's own: every session
// hammers the same element on purpose — contention is the measurement — and a
// dedicated one cannot collide with anything else observing the repository.
const DefaultElementPath = "OrderingProbe"

// Default topics. The BaSyx repository feature and the adapter must publish to
// *different* topics: they run side by side against one load, and a shared
// topic would merge the two sequences the comparison is drawn from. The
// write-path arms deliberately share `submodel-events`, which is why that
// default cannot be reused for both here.
//
// BaSyx keeps its own default and the *adapter* is moved, because the adapter's
// topic is ours to set through SINK_TOPIC while BaSyx' is a property of the
// runtime. On Kafka that default is `submodel-events`, verified live during the
// write-path bring-up. On MQTT the feature publishes one topic *per element*,
// verified live during this run's bring-up — so the default is
// derived from the probe rather than fixed.
const (
	DefaultBasyxKafkaTopic = "submodel-events"
	DefaultAdapterTopic    = "ordering-adapter"
	// DefaultOutboxTopic is where the ordering stack points BaSyx Go's outbox
	// (BASYX_EVENTING_KAFKA_TOPIC); BaSyx Go's own default, basyx.events, is
	// not used so the topic names the run's purpose like the others do.
	DefaultOutboxTopic = "basyx-outbox-events"

	// BasyxMQTTTopicRoot and BasyxMQTTRepositoryID are the first two levels of
	// the MQTT feature's topic hierarchy. `sm-repo` is the submodel
	// repository's id; nothing in the compose stack sets it, so it is BaSyx'
	// own default and would move with a configured repository id.
	BasyxMQTTTopicRoot    = "sm-repository"
	BasyxMQTTRepositoryID = "sm-repo"
)

// BasyxMQTTTopic builds the topic BaSyx Java's MQTT submodel-repository feature
// publishes a $value update of one element on:
//
//	sm-repository/sm-repo/submodels/<b64url(id)>/submodelElements/<idShortPath>/value/updated
//
// Observed live on 2.0.0-milestone-17. Since milestone-14 a $value PATCH
// publishes on .../value/updated. milestone-10 used .../updated for it (m17's
// code keeps that topic for full-element updates), so a subscription to the
// old topic would see nothing and read as total loss.
//
// Both encodings are as observed, not as assumed: the submodel id is base64url
// **without padding** (`urn:a?aa` → `dXJuOmE_YWE`, the same encoding the REST
// API uses in its path segments), and the idShort path stays dotted —
// `Nest.Inner` is one topic level, not two.
//
// A concrete topic rather than the `sm-repository/#` wildcard the harness used
// to default to: both arms publish to the same broker, and a wildcard that also
// swallowed the adapter's topic would merge the two sequences the comparison is
// drawn from without tripping the equality check below.
func BasyxMQTTTopic(submodelID, elementPath string) string {
	return fmt.Sprintf("%s/%s/submodels/%s/submodelElements/%s/value/updated",
		BasyxMQTTTopicRoot, BasyxMQTTRepositoryID,
		base64.RawURLEncoding.EncodeToString([]byte(submodelID)), elementPath)
}

// defaultBasyxTopic is the topic BaSyx' own events are expected on for the
// given transport. On MQTT the topic names the probe, so it can only be built
// once the submodel is known; an empty result means "derive it later", which
// ResolveBasyxTopic does after discovery has run.
func defaultBasyxTopic(transport Transport, submodelID, elementPath string) string {
	if transport != TransportMQTT {
		return DefaultBasyxKafkaTopic
	}
	if submodelID == "" {
		return ""
	}
	return BasyxMQTTTopic(submodelID, elementPath)
}

// Config holds one run's parameters, read from ORDERING_* env vars.
type Config struct {
	// ConfigLabel names the run the numbers belong to, e.g. "mongo-kafka"
	// (ORDERING_CONFIG). Empty means no run was requested — the integration
	// entry skips.
	ConfigLabel string
	// BasyxURL is the AAS environment base URL (ORDERING_BASYX_URL). BaSyx
	// serves the API at the root — no /api/v3.0 prefix.
	BasyxURL string
	// Transport selects the broker both arms publish over
	// (ORDERING_TRANSPORT).
	Transport Transport
	// KafkaBrokers is the bootstrap server list (ORDERING_KAFKA_BROKERS).
	KafkaBrokers string
	// MQTTURL is the broker URL (ORDERING_MQTT_URL).
	MQTTURL string
	// NATSURL is the NATS server URL (ORDERING_NATS_URL).
	NATSURL string
	// BasyxTopic carries BaSyx' own in-band events, AdapterTopic the
	// adapter's IDTA events (ORDERING_BASYX_TOPIC, ORDERING_ADAPTER_TOPIC).
	// On MQTT, BasyxTopic names the probe element and is empty here until
	// ResolveBasyxTopic has run — see there.
	BasyxTopic   string
	AdapterTopic string
	// MongoURI, MongoDatabase and MongoCollection address the collection the
	// ground-truth change stream is opened on (ORDERING_MONGODB_URI,
	// ORDERING_MONGO_DB, ORDERING_MONGO_COLLECTION).
	MongoURI        string
	MongoDatabase   string
	MongoCollection string
	// Backend selects which ground-truth reader the run opens, derived from
	// whether the PostgreSQL DSNs are set rather than named separately: a run
	// configured for one backend and labelled for the other would score the
	// adapter against a yardstick watching a database nothing wrote to, and
	// report every commit as lost.
	Backend Backend
	// PGQueryURI and PGReplURI address the PostgreSQL ground truth
	// (ORDERING_PG_QUERY_URI, ORDERING_PG_REPL_URI). Setting both selects the
	// PostgreSQL backend; ReplURI must carry replication=database.
	PGQueryURI string
	PGReplURI  string
	// SubmodelID is the submodel holding the probe element
	// (ORDERING_SUBMODEL_ID). Empty means "discover one from the repository".
	SubmodelID string
	// ElementPath is the probe element's idShort path (ORDERING_ELEMENT).
	ElementPath string
	// Workload selects what the cells drive (ORDERING_WORKLOAD): the value
	// sweep, the rename-under-load workload, the delete-under-load workload or
	// the nested workload. Defaults to the value sweep.
	//
	// Note that the rename, delete and nested workloads *move* the probe as
	// part of preparing themselves, so SubmodelID and ElementPath above are
	// what the run started from, not necessarily what it ended up writing to.
	Workload WorkloadKind
	// PCNSubmodels is K, the number of PCN submodels each cell of the pcn
	// workload writes to (ORDERING_PCN_SUBMODELS). Defaults to the highest
	// concurrency level and may not be below it: every session needs
	// submodels of its own — see PCNWorkload. Zero for other workloads.
	PCNSubmodels int
	// SubmodelIDs lists every submodel the workload writes to, set by a
	// workload that spreads over several (pcn). Empty means SubmodelID alone.
	SubmodelIDs []string
	// SubmodelBytes is the dataset's target size in bytes for one submodel
	// (ORDERING_SUBMODEL_BYTES). It is the axis the submodel-size stage of the
	// commit-to-broker measurement varies; recorded so the aggregated report
	// can lay a size sweep out against the probe placement. Zero when the run
	// does not state one.
	SubmodelBytes int
	// StackStart names the stack start this run is measured on
	// (ORDERING_STACK_START), recorded in the result file. Empty when the
	// caller does not state one.
	StackStart string
	// Concurrency is the sweep's session counts (ORDERING_CONCURRENCY,
	// comma-separated).
	Concurrency []int
	// Rates is the fixed total write rate per concurrency level in writes per
	// second (ORDERING_RATE, comma-separated, in the order of Concurrency; one
	// value applies to every level). Empty means closed loop, as does 0 for a
	// level. Only the pcn workload paces its writes, so the variable is refused
	// for every other workload rather than silently ignored. See RateFor.
	Rates []float64
	// Ops is the number of writes per sweep cell (ORDERING_OPS), spread over
	// the cell's sessions.
	Ops int
	// GateOps is the write count of the single-session sanity gate that runs
	// before the sweep (ORDERING_GATE_OPS). Without concurrency every counter
	// must be zero; if it is not, the harness is measuring itself and no
	// number from the sweep means anything.
	GateOps int
	// Settle is how long the recorders keep reading after the last write
	// before a cell is considered drained (ORDERING_SETTLE). Too short and
	// late events read as loss.
	Settle time.Duration
	// OutDir is where result JSONs land (ORDERING_OUT), relative to the
	// package directory where `go test` runs.
	OutDir string
	// AdapterContainer is the container whose log the span collector reads
	// (ORDERING_ADAPTER_CONTAINER). The adapter runs as a compose service and
	// its EVENT_METRICS=log lines land in the container's log; the name is
	// fixed across every ordering arm (aas-adapter-submodel).
	AdapterContainer string
	// IncludeBridge opts a run into the third arm, cmd/bridge, the
	// BasicEventElement-driven router (ORDERING_INCLUDE_BRIDGE). It defaults
	// off: Backend.Arms() must stay exactly what every existing arm
	// (mongo-kafka-c2a/c2b, mongo-mqtt-c2b, postgres-kafka) already reproduces
	// without a bridge overlay or a BasicEventElement registration, so this is
	// additive rather than folded into Backend.Arms() itself. See Arms.
	IncludeBridge bool
	// BridgeTopic carries the bridge's IDTA events (ORDERING_BRIDGE_TOPIC),
	// only meaningful when IncludeBridge is set. Distinct from AdapterTopic
	// for the same reason BasyxTopic and AdapterTopic must differ: all arms
	// run against one load, and a shared topic would merge the sequences the
	// comparison is drawn from.
	BridgeTopic string
	// BridgeContainer is the container whose log the span collector reads for
	// the bridge arm (ORDERING_BRIDGE_CONTAINER) — cmd/bridge wires the same
	// wiring.NewSpanRecorder as the adapter, so span decomposition works the
	// same way once this points at the bridge's own compose service.
	BridgeContainer string
	// BasyxContainer is the BaSyx Java container whose log the harness reads
	// on MQTT runs to count the publishes BaSyx rejected and only logged
	// (ORDERING_BASYX_CONTAINER, see RejectCounter).
	BasyxContainer string
	// IncludeOutbox opts a run into the BaSyx Go outbox arm
	// (ORDERING_INCLUDE_OUTBOX): the PCNs BaSyx Go writes into its own outbox
	// and delivers to Kafka, measured on the same commits as the adapter. Only
	// valid on PostgreSQL over Kafka with the pcn workload — BaSyx Go's outbox
	// publishes nothing else, and an arm that can never see an event would
	// only abort the run after the gate.
	IncludeOutbox bool
	// OutboxTopic carries BaSyx Go's outbox CloudEvents
	// (ORDERING_OUTBOX_TOPIC), distinct from every other arm's topic.
	OutboxTopic string
}

// HasBasyxArm reports whether the run has an in-band BaSyx arm: BaSyx Java on
// MongoDB over Kafka or MQTT. BaSyx Go ships no in-request publisher, and BaSyx
// Java none for NATS, so those runs score the adapter alone.
func (c Config) HasBasyxArm() bool {
	return c.Backend != BackendPostgres && c.Transport != TransportNATS
}

// Arms lists the arms this run actually measures: Backend.Arms() without
// ArmBasyx when the run has no in-band BaSyx arm (HasBasyxArm), plus ArmBridge
// when IncludeBridge is set. Kept separate from Backend.Arms() itself so every
// existing arm keeps working unmodified without a bridge overlay or a
// BasicEventElement registration — see IncludeBridge.
func (c Config) Arms() []Arm {
	arms := c.Backend.Arms()
	if !c.HasBasyxArm() {
		arms = slices.DeleteFunc(slices.Clone(arms), func(a Arm) bool { return a == ArmBasyx })
	}
	if c.IncludeBridge {
		arms = append(arms, ArmBridge)
	}
	if c.IncludeOutbox {
		arms = append(arms, ArmBasyxOutbox)
	}
	return arms
}

func envInt(getenv func(string) string, key string, def, minimum int) (int, error) {
	raw := getenv(key)
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("ordering: %s=%q: %w", key, raw, err)
	}
	if n < minimum {
		return 0, fmt.Errorf("ordering: %s=%d: must be >= %d", key, n, minimum)
	}
	return n, nil
}

// envBool reads an opt-in switch. Unset, "0" and "false" are off, "1" and
// "true" are on, and anything else is refused: "0" must not switch an arm on.
func envBool(getenv func(string) string, key string) (bool, error) {
	switch raw := strings.TrimSpace(getenv(key)); strings.ToLower(raw) {
	case "", "0", "false":
		return false, nil
	case "1", "true":
		return true, nil
	default:
		return false, fmt.Errorf("ordering: %s=%q: want 1/true or 0/false", key, raw)
	}
}

func envString(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}

// transportFromLabel reads the transport off the run label, which by
// convention carries the transport name as a dash-separated token
// (mongo-kafka, mongo-mqtt, optionally followed by workload and size
// suffixes). It keeps the documented one-variable invocation honest: a run
// cannot be labelled "mqtt" while measuring Kafka unless someone says so
// explicitly via ORDERING_TRANSPORT.
func transportFromLabel(label string) string {
	if strings.Contains(strings.ToLower(label), "-"+string(TransportMQTT)) {
		return string(TransportMQTT)
	}
	if strings.Contains(strings.ToLower(label), "-"+string(TransportNATS)) {
		return string(TransportNATS)
	}
	return string(TransportKafka)
}

// LoadConfig reads the run parameters via getenv (pass os.Getenv), applying
// defaults for everything but the arm label.
func LoadConfig(getenv func(string) string) (Config, error) {
	label := getenv("ORDERING_CONFIG")
	transport, err := ParseTransport(envString(getenv, "ORDERING_TRANSPORT", transportFromLabel(label)))
	if err != nil {
		return Config{}, err
	}

	submodelID := getenv("ORDERING_SUBMODEL_ID")
	elementPath := envString(getenv, "ORDERING_ELEMENT", DefaultElementPath)

	cfg := Config{
		ConfigLabel:      label,
		BasyxURL:         envString(getenv, "ORDERING_BASYX_URL", "http://localhost:8081"),
		Transport:        transport,
		KafkaBrokers:     envString(getenv, "ORDERING_KAFKA_BROKERS", "localhost:9093"),
		MQTTURL:          envString(getenv, "ORDERING_MQTT_URL", "tcp://localhost:1883"),
		NATSURL:          envString(getenv, "ORDERING_NATS_URL", "nats://localhost:4222"),
		BasyxTopic:       envString(getenv, "ORDERING_BASYX_TOPIC", defaultBasyxTopic(transport, submodelID, elementPath)),
		AdapterTopic:     envString(getenv, "ORDERING_ADAPTER_TOPIC", DefaultAdapterTopic),
		MongoURI:         envString(getenv, "ORDERING_MONGODB_URI", "mongodb://mongoAdmin:mongoPassword@localhost:27017/aas-env?authSource=admin&directConnection=true"),
		MongoDatabase:    envString(getenv, "ORDERING_MONGO_DB", "aas-env"),
		MongoCollection:  envString(getenv, "ORDERING_MONGO_COLLECTION", "submodel-repo"),
		SubmodelID:       submodelID,
		ElementPath:      elementPath,
		PGQueryURI:       getenv("ORDERING_PG_QUERY_URI"),
		PGReplURI:        getenv("ORDERING_PG_REPL_URI"),
		OutDir:           envString(getenv, "ORDERING_OUT", "results"),
		AdapterContainer: envString(getenv, "ORDERING_ADAPTER_CONTAINER", "aas-adapter-submodel"),
		BridgeTopic:      envString(getenv, "ORDERING_BRIDGE_TOPIC", "ordering-bridge"),
		BridgeContainer:  envString(getenv, "ORDERING_BRIDGE_CONTAINER", "aas-bridge-submodel"),
		BasyxContainer:   envString(getenv, "ORDERING_BASYX_CONTAINER", "aas-environment"),
		OutboxTopic:      envString(getenv, "ORDERING_OUTBOX_TOPIC", DefaultOutboxTopic),
	}
	if cfg.IncludeBridge, err = envBool(getenv, "ORDERING_INCLUDE_BRIDGE"); err != nil {
		return Config{}, err
	}
	if cfg.IncludeOutbox, err = envBool(getenv, "ORDERING_INCLUDE_OUTBOX"); err != nil {
		return Config{}, err
	}
	if cfg.Backend, err = resolveBackend(cfg.PGQueryURI, cfg.PGReplURI); err != nil {
		return Config{}, err
	}
	if cfg.Workload, err = ParseWorkload(getenv("ORDERING_WORKLOAD")); err != nil {
		return Config{}, err
	}
	if cfg.SubmodelBytes, err = envInt(getenv, "ORDERING_SUBMODEL_BYTES", 0, 0); err != nil {
		return Config{}, err
	}
	cfg.StackStart = strings.TrimSpace(getenv("ORDERING_STACK_START"))
	if err := cfg.checkOutbox(); err != nil {
		return Config{}, err
	}
	if err := cfg.checkTopicsDistinct(); err != nil {
		return Config{}, err
	}

	if cfg.Ops, err = envInt(getenv, "ORDERING_OPS", 500, 1); err != nil {
		return Config{}, err
	}
	if cfg.GateOps, err = envInt(getenv, "ORDERING_GATE_OPS", DefaultGateOps, 1); err != nil {
		return Config{}, err
	}

	settle := envString(getenv, "ORDERING_SETTLE", "15s")
	if cfg.Settle, err = time.ParseDuration(settle); err != nil {
		return Config{}, fmt.Errorf("ordering: ORDERING_SETTLE=%q: %w", settle, err)
	}

	raw := envString(getenv, "ORDERING_CONCURRENCY", "1,2,5,10,20,50")
	for _, part := range strings.Split(raw, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			return Config{}, fmt.Errorf("ordering: ORDERING_CONCURRENCY=%q: %w", raw, err)
		}
		if n < 1 {
			return Config{}, fmt.Errorf("ordering: ORDERING_CONCURRENCY=%q: levels must be >= 1", raw)
		}
		cfg.Concurrency = append(cfg.Concurrency, n)
	}
	if cfg.Rates, err = parseRates(envString(getenv, "ORDERING_RATE", ""), cfg.Concurrency, cfg.Workload); err != nil {
		return Config{}, err
	}
	if cfg.Workload == WorkloadPCN {
		maxC := slices.Max(cfg.Concurrency)
		if cfg.PCNSubmodels, err = envInt(getenv, "ORDERING_PCN_SUBMODELS", maxC, 1); err != nil {
			return Config{}, err
		}
		// Checked here, not only when the cell runs: the gate and the lower
		// levels would otherwise be measured before the run fails.
		if cfg.PCNSubmodels < maxC {
			return Config{}, fmt.Errorf("ordering: ORDERING_PCN_SUBMODELS=%d is below the highest concurrency level %d — "+
				"sessions would share a PCN submodel, and BaSyx Go can then duplicate a PCN", cfg.PCNSubmodels, maxC)
		}
	}
	return cfg, nil
}

// resolveBackend picks the ground-truth backend from the PostgreSQL DSNs.
//
// Both or neither. One alone is always a mistake — the reader needs an ordinary
// connection to resolve the probe element *and* a replication connection to
// stream the WAL — and defaulting the missing one silently would fall back to
// MongoDB, which on a PostgreSQL stack means a change stream against a database
// nothing writes to and a run that reports total event loss on every arm.
func resolveBackend(queryURI, replURI string) (Backend, error) {
	switch {
	case queryURI == "" && replURI == "":
		return BackendMongo, nil
	case queryURI != "" && replURI != "":
		return BackendPostgres, nil
	case queryURI == "":
		return "", fmt.Errorf("ordering: ORDERING_PG_REPL_URI is set but ORDERING_PG_QUERY_URI is not — " +
			"the PostgreSQL ground truth needs both, and running without it would score the arms " +
			"against a MongoDB change stream nothing is writing to")
	default:
		return "", fmt.Errorf("ordering: ORDERING_PG_QUERY_URI is set but ORDERING_PG_REPL_URI is not — " +
			"the PostgreSQL ground truth needs both (the replication DSN must carry replication=database)")
	}
}

// checkOutbox rejects an outbox arm on a run where BaSyx Go's outbox cannot
// publish what the arm scores. The arm reads PCN CloudEvents off Kafka; BaSyx
// Go only exists on PostgreSQL, only its Kafka sink is wired, and only the pcn
// workload writes records that produce a PCN. Any other combination records
// nothing and would fail the soundness check only after the gate had run.
func (c *Config) checkOutbox() error {
	if !c.IncludeOutbox {
		return nil
	}
	if c.Backend != BackendPostgres {
		return fmt.Errorf("ordering: ORDERING_INCLUDE_OUTBOX needs the PostgreSQL backend — BaSyx Go's outbox is the arm, "+
			"and the backend is %q", c.Backend)
	}
	if c.Transport != TransportKafka {
		return fmt.Errorf("ordering: ORDERING_INCLUDE_OUTBOX needs the Kafka transport — BaSyx Go's outbox sink is Kafka, "+
			"and the transport is %q", c.Transport)
	}
	if c.Workload != WorkloadPCN {
		return fmt.Errorf("ordering: ORDERING_INCLUDE_OUTBOX needs ORDERING_WORKLOAD=%s — BaSyx Go's outbox only "+
			"publishes PCNs, and workload %q writes no record", WorkloadPCN, c.Workload)
	}
	return nil
}

// ResolveBasyxTopic fills in the BaSyx topic once the probe submodel is known,
// and must be called after discovery and before the recorders start.
//
// It exists because of MQTT: there the feature publishes one topic per element,
// so the topic cannot be named until the probe is. On Kafka, and whenever
// ORDERING_BASYX_TOPIC pins one explicitly, the topic is already set and this
// only re-runs the collision check — cheap, and it keeps the caller from having
// to know which case it is in.
func (c *Config) ResolveBasyxTopic() error {
	if c.BasyxTopic == "" {
		if c.SubmodelID == "" {
			return fmt.Errorf("ordering: cannot derive the BaSyx MQTT topic without a probe submodel — " +
				"set ORDERING_SUBMODEL_ID, or ORDERING_BASYX_TOPIC to pin the topic directly")
		}
		c.BasyxTopic = BasyxMQTTTopic(c.SubmodelID, c.ElementPath)
	}
	return c.checkTopicsDistinct()
}

// checkTopicsDistinct rejects a configuration in which both arms would land on
// one topic. The two arms run at the same time against one load, so a shared
// topic would merge the very sequences the comparison is drawn from — and the
// merged sequence would look plausible rather than obviously broken.
//
// Equality is a sufficient test only against concrete topics, so on MQTT
// concreteness is enforced rather than assumed: a filter containing `+` or `#`
// can swallow the other arm without ever being equal to it — `sm-repository/#`
// (the harness' own former default) versus a topic under it is exactly that
// case, and an overridden ORDERING_ADAPTER_TOPIC could reintroduce it from the
// other side. Rejecting wildcards outright is cheaper and less breakable than
// reasoning about filter overlap, and nothing about this measurement needs one.
func (c *Config) checkTopicsDistinct() error {
	if c.BasyxTopic != "" && c.BasyxTopic == c.AdapterTopic {
		return fmt.Errorf("ordering: ORDERING_BASYX_TOPIC and ORDERING_ADAPTER_TOPIC are both %q — "+
			"the two arms run at the same time and one topic would merge the sequences being compared", c.BasyxTopic)
	}
	if c.IncludeBridge {
		if c.BridgeTopic == c.AdapterTopic {
			return fmt.Errorf("ordering: ORDERING_BRIDGE_TOPIC and ORDERING_ADAPTER_TOPIC are both %q — "+
				"both arms run at the same time and one topic would merge the sequences being compared", c.BridgeTopic)
		}
		if c.BasyxTopic != "" && c.BridgeTopic == c.BasyxTopic {
			return fmt.Errorf("ordering: ORDERING_BRIDGE_TOPIC and ORDERING_BASYX_TOPIC are both %q — "+
				"both arms run at the same time and one topic would merge the sequences being compared", c.BridgeTopic)
		}
	}
	if c.IncludeOutbox {
		others := map[string]string{
			"ORDERING_ADAPTER_TOPIC": c.AdapterTopic,
			"ORDERING_BASYX_TOPIC":   c.BasyxTopic,
		}
		if c.IncludeBridge {
			others["ORDERING_BRIDGE_TOPIC"] = c.BridgeTopic
		}
		for name, topic := range others {
			if topic != "" && topic == c.OutboxTopic {
				return fmt.Errorf("ordering: ORDERING_OUTBOX_TOPIC and %s are both %q — "+
					"both arms run at the same time and one topic would merge the sequences being compared", name, topic)
			}
		}
	}
	if c.Transport != TransportMQTT {
		return nil
	}
	topics := map[string]string{
		"ORDERING_BASYX_TOPIC":   c.BasyxTopic,
		"ORDERING_ADAPTER_TOPIC": c.AdapterTopic,
	}
	if c.IncludeBridge {
		topics["ORDERING_BRIDGE_TOPIC"] = c.BridgeTopic
	}
	for name, topic := range topics {
		if strings.ContainsAny(topic, "+#") {
			return fmt.Errorf("ordering: %s=%q is a wildcard filter — the two arms share a broker, "+
				"and a filter that also matches the other arm's topic would merge the sequences "+
				"being compared without ever being equal to it; name one concrete topic", name, topic)
		}
	}
	return nil
}

// parseRates reads ORDERING_RATE. Empty and an all-zero list both mean closed
// loop and return nil, so a closed-loop run never records rates and keeps its
// label and result shape.
func parseRates(raw string, levels []int, workload WorkloadKind) ([]float64, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	if workload != WorkloadPCN {
		return nil, fmt.Errorf("ordering: ORDERING_RATE=%q is only implemented for ORDERING_WORKLOAD=pcn, got %q", raw, workload)
	}
	var rates []float64
	paced := false
	for _, part := range strings.Split(raw, ",") {
		r, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
		if err != nil {
			return nil, fmt.Errorf("ordering: ORDERING_RATE=%q: %w", raw, err)
		}
		if r < 0 || math.IsNaN(r) || math.IsInf(r, 0) {
			return nil, fmt.Errorf("ordering: ORDERING_RATE=%q: rates must be finite and >= 0", raw)
		}
		paced = paced || r > 0
		rates = append(rates, r)
	}
	if len(rates) != 1 && len(rates) != len(levels) {
		return nil, fmt.Errorf("ordering: ORDERING_RATE=%q has %d values for %d concurrency levels; give one value or one per level",
			raw, len(rates), len(levels))
	}
	if !paced {
		return nil, nil
	}
	return rates, nil
}

// RatesPerLevel is the fixed write rate of every concurrency level, in the
// order of the levels, with a single ORDERING_RATE value written out for each.
// Nil for closed loop. The result file records this form, so "40" and "40,40"
// over two levels store the same rates. run-ordering.sh still puts the raw
// value on the label (-r40 vs -r40-40), so the two spellings stay apart in
// the aggregate: they are split, never folded into a wrong distribution.
func (c Config) RatesPerLevel() []float64 {
	if len(c.Rates) == 0 {
		return nil
	}
	out := make([]float64, len(c.Concurrency))
	for i, n := range c.Concurrency {
		out[i] = c.RateFor(n)
	}
	return out
}

// RateFor is the fixed write rate for a cell of the given session count, zero
// for closed loop. The single-session gate takes the rate of level 1 when the
// sweep has one, else the rate of the lowest level: it is the gentlest load the
// run states.
func (c Config) RateFor(sessions int) float64 {
	switch {
	case len(c.Rates) == 0:
		return 0
	case len(c.Rates) == 1:
		return c.Rates[0]
	}
	lowest := 0
	for i, n := range c.Concurrency {
		if n == sessions {
			return c.Rates[i]
		}
		if n < c.Concurrency[lowest] {
			lowest = i
		}
	}
	return c.Rates[lowest]
}
