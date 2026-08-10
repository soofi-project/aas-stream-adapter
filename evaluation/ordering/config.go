package ordering

import (
	"fmt"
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
)

// ParseTransport maps a configuration string onto a Transport.
func ParseTransport(s string) (Transport, error) {
	switch Transport(strings.ToLower(strings.TrimSpace(s))) {
	case TransportKafka:
		return TransportKafka, nil
	case TransportMQTT:
		return TransportMQTT, nil
	default:
		return "", fmt.Errorf("ordering: unknown transport %q (want %q or %q)", s, TransportKafka, TransportMQTT)
	}
}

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
// write-path bring-up. On MQTT the feature publishes under a topic hierarchy
// whose exact shape has not been observed here, so the default is a wildcard
// filter and the README makes confirming it a bring-up step.
const (
	DefaultBasyxKafkaTopic = "submodel-events"
	DefaultBasyxMQTTFilter = "sm-repository/#"
	DefaultAdapterTopic    = "ordering-adapter"
)

// defaultBasyxTopic is the topic or filter BaSyx' own events are expected on
// for the given transport.
func defaultBasyxTopic(transport Transport) string {
	if transport == TransportMQTT {
		return DefaultBasyxMQTTFilter
	}
	return DefaultBasyxKafkaTopic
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
	// BasyxTopic carries BaSyx' own in-band events, AdapterTopic the
	// adapter's IDTA events (ORDERING_BASYX_TOPIC, ORDERING_ADAPTER_TOPIC).
	BasyxTopic   string
	AdapterTopic string
	// MongoURI, MongoDatabase and MongoCollection address the collection the
	// ground-truth change stream is opened on (ORDERING_MONGODB_URI,
	// ORDERING_MONGO_DB, ORDERING_MONGO_COLLECTION).
	MongoURI        string
	MongoDatabase   string
	MongoCollection string
	// SubmodelID is the submodel holding the probe element
	// (ORDERING_SUBMODEL_ID). Empty means "discover one from the repository".
	SubmodelID string
	// ElementPath is the probe element's idShort path (ORDERING_ELEMENT).
	ElementPath string
	// Concurrency is the sweep's session counts (ORDERING_CONCURRENCY,
	// comma-separated).
	Concurrency []int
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

func envString(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}

// transportFromLabel reads the transport off the run label, which by
// convention ends in the transport name (mongo-kafka, mongo-mqtt). It keeps
// the documented one-variable invocation honest: a run cannot be labelled
// "mqtt" while measuring Kafka unless someone says so explicitly via
// ORDERING_TRANSPORT.
func transportFromLabel(label string) string {
	if strings.HasSuffix(strings.ToLower(label), "-"+string(TransportMQTT)) {
		return string(TransportMQTT)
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

	cfg := Config{
		ConfigLabel:     label,
		BasyxURL:        envString(getenv, "ORDERING_BASYX_URL", "http://localhost:8081"),
		Transport:       transport,
		KafkaBrokers:    envString(getenv, "ORDERING_KAFKA_BROKERS", "localhost:9093"),
		MQTTURL:         envString(getenv, "ORDERING_MQTT_URL", "tcp://localhost:1883"),
		BasyxTopic:      envString(getenv, "ORDERING_BASYX_TOPIC", defaultBasyxTopic(transport)),
		AdapterTopic:    envString(getenv, "ORDERING_ADAPTER_TOPIC", DefaultAdapterTopic),
		MongoURI:        envString(getenv, "ORDERING_MONGODB_URI", "mongodb://mongoAdmin:mongoPassword@localhost:27017/aas-env?authSource=admin&directConnection=true"),
		MongoDatabase:   envString(getenv, "ORDERING_MONGO_DB", "aas-env"),
		MongoCollection: envString(getenv, "ORDERING_MONGO_COLLECTION", "submodel-repo"),
		SubmodelID:      getenv("ORDERING_SUBMODEL_ID"),
		ElementPath:     envString(getenv, "ORDERING_ELEMENT", DefaultElementPath),
		OutDir:          envString(getenv, "ORDERING_OUT", "results"),
	}
	if cfg.BasyxTopic == cfg.AdapterTopic {
		return Config{}, fmt.Errorf("ordering: ORDERING_BASYX_TOPIC and ORDERING_ADAPTER_TOPIC are both %q — "+
			"the two arms run at the same time and one topic would merge the sequences being compared", cfg.BasyxTopic)
	}

	if cfg.Ops, err = envInt(getenv, "ORDERING_OPS", 500, 1); err != nil {
		return Config{}, err
	}
	if cfg.GateOps, err = envInt(getenv, "ORDERING_GATE_OPS", 100, 1); err != nil {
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
	return cfg, nil
}
