package ordering

import (
	"strings"
	"testing"
	"time"
)

// sizeRun builds a result for the size-axis renderer: one label, one dataset
// size, the adapter arm at N=1 and N=10 with the given p50s.
func sizeRun(label string, bytes int, workload string, backend Backend, n1, n10 time.Duration) Result {
	r := Result{
		Config:        label,
		Backend:       backend,
		Transport:     TransportKafka,
		Workload:      workload,
		SubmodelBytes: bytes,
	}
	if r.Workload == "" {
		r.Workload = string(WorkloadValueSweep)
	}
	cell := CellResult{Concurrency: 10}
	cell.Arms = append(cell.Arms, ArmResult{Arm: ArmAdapter, Latency: Latency{Samples: 100, P50: n10}})
	r.Cells = append(r.Cells, cell)
	if n1 != 0 {
		cell1 := CellResult{Concurrency: 1}
		cell1.Arms = append(cell1.Arms, ArmResult{Arm: ArmAdapter, Latency: Latency{Samples: 100, P50: n1}})
		r.Cells = append(r.Cells, cell1)
	}
	return r
}

// TestSizeAxisFoldsSizesPerBackendAndPlacement: the renderer must lay each
// backend's top-level and nested placements out over the sizes they were
// measured at, with the ratio relative to the smallest size of each group.
func TestRenderSizeAxisLaysSizesOutPerBackendAndPlacement(t *testing.T) {
	results := []Result{
		// MongoDB: both placements scale with the document, so the ratio rises
		// with the size either way.
		sizeRun("mongo-kafka-8800", 8800, "", BackendMongo, 2*time.Millisecond, 130*time.Millisecond),
		sizeRun("mongo-kafka-200k", 200000, "", BackendMongo, 45*time.Millisecond, 175*time.Millisecond),
		sizeRun("mongo-kafka-nested-8800", 8800, "nested", BackendMongo, 2*time.Millisecond, 130*time.Millisecond),
		sizeRun("mongo-kafka-nested-200k", 200000, "nested", BackendMongo, 45*time.Millisecond, 175*time.Millisecond),
		// PostgreSQL: the nested placement is where the size reaches the publish
		// path, so its ratio rises while the top-level one stays flat.
		sizeRun("postgres-kafka-8800", 8800, "", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-200k", 200000, "", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-nested-8800", 8800, "nested", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-nested-200k", 200000, "nested", BackendPostgres, 45*time.Millisecond, 50*time.Millisecond),
	}
	aggs := AggregateLatency(results)
	if len(aggs) != len(results) {
		t.Fatalf("got %d aggregates, want %d (labels must not be merged)", len(aggs), len(results))
	}

	// The aggregate must have carried Workload and SubmodelBytes through.
	for _, agg := range aggs {
		if agg.Workload == "" {
			t.Errorf("%s: workload not recorded", agg.Config)
		}
		if agg.SubmodelBytes == 0 {
			t.Errorf("%s: submodel size not recorded", agg.Config)
		}
	}

	report := renderSizeAxis(aggs)
	if !strings.Contains(report, "Submodel-size axis") {
		t.Fatal("the size-axis heading is missing")
	}
	for _, want := range []string{
		"| mongodb | kafka | top-level | 8800 B",
		"| mongodb | kafka | top-level | 200000 B",
		"| mongodb | kafka | nested | 8800 B",
		"| mongodb | kafka | nested | 200000 B",
		"| postgresql | kafka | top-level | 8800 B",
		"| postgresql | kafka | top-level | 200000 B",
		"| postgresql | kafka | nested | 8800 B",
		"| postgresql | kafka | nested | 200000 B",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("size table missing row %q\n%s", want, report)
		}
	}
}

// TestRenderSizeAxisRatioFollowsThePlacement: the ratio is what the finding
// reads. MongoDB must show a growing ratio for *both* placements (the document
// is rewritten wherever the probe sits), PostgreSQL only for the nested one.
func TestRenderSizeAxisRatioFollowsThePlacement(t *testing.T) {
	results := []Result{
		sizeRun("mongo-kafka-8800", 8800, "", BackendMongo, 2*time.Millisecond, 10*time.Millisecond),
		sizeRun("mongo-kafka-200k", 200000, "", BackendMongo, 45*time.Millisecond, 175*time.Millisecond),
		sizeRun("postgres-kafka-8800", 8800, "", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-200k", 200000, "", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-nested-8800", 8800, "nested", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-nested-200k", 200000, "nested", BackendPostgres, 45*time.Millisecond, 50*time.Millisecond),
	}
	report := renderSizeAxis(AggregateLatency(results))

	// MongoDB top-level N=1: 45/2 = 22.50x.
	if !strings.Contains(report, "| mongodb | kafka | top-level | 200000 B | 45.0 ms | 175.0 ms | 22.50× | 17.50× |") {
		t.Errorf("mongodb top-level 200k row wrong:\n%s", report)
	}
	// PostgreSQL top-level stays flat at N=1: 2/2 = 1.00x.
	if !strings.Contains(report, "| postgresql | kafka | top-level | 200000 B | 2.0 ms | 5.0 ms | 1.00× | 1.00× |") {
		t.Errorf("postgresql top-level 200k row wrong:\n%s", report)
	}
	// PostgreSQL nested N=1: 45/2 = 22.50x.
	if !strings.Contains(report, "| postgresql | kafka | nested | 200000 B | 45.0 ms | 50.0 ms | 22.50× | 10.00× |") {
		t.Errorf("postgresql nested 200k row wrong:\n%s", report)
	}
}

// A run that does not record its size has no business on the size axis: a
// column for it would compare runs seeded at unknown sizes. The renderer must
// not invent one.
func TestRenderSizeAxisSkipsRunsWithoutASize(t *testing.T) {
	results := []Result{
		sizeRun("mongo-kafka", 0, "", BackendMongo, 2*time.Millisecond, 10*time.Millisecond),
	}
	if got := renderSizeAxis(AggregateLatency(results)); got != "" {
		t.Errorf("renderSizeAxis = %q, want empty for a run without a size", got)
	}
}

// The identity workloads probe structures the size axis does not measure, so a
// rename run must not land on the axis even if it carries a size.
func TestRenderSizeAxisSkipsIdentityWorkloads(t *testing.T) {
	results := []Result{
		sizeRun("postgres-kafka-rename-200k", 200000, "rename", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
	}
	if got := renderSizeAxis(AggregateLatency(results)); got != "" {
		t.Errorf("renderSizeAxis = %q, want empty for a rename run", got)
	}
}

// A Kafka figure and an MQTT figure are not the same quantity (an MQTT
// PUBACK versus Kafka's acks=all), so a size axis that folded both transports into one
// group would build a ratio base out of incomparable numbers — the same defect
// the report's main table warns about. Groups must stay apart by transport.
func TestRenderSizeAxisKeepsTransportsApart(t *testing.T) {
	kafka := sizeRun("mongo-kafka-8800", 8800, "", BackendMongo, 2*time.Millisecond, 10*time.Millisecond)
	kafka.Config = "mongo-kafka-nested-8800"
	kafka.Workload = "nested"
	mqtt := sizeRun("mongo-mqtt-8800", 8800, "", BackendMongo, 2*time.Millisecond, 10*time.Millisecond)
	mqtt.Transport = TransportMQTT
	mqtt.Config = "mongo-mqtt-nested-8800"
	mqtt.Workload = "nested"
	report := renderSizeAxis(AggregateLatency([]Result{kafka, mqtt}))

	if !strings.Contains(report, "| mongodb | kafka | nested | 8800 B |") {
		t.Errorf("kafka nested row missing:\n%s", report)
	}
	if !strings.Contains(report, "| mongodb | mqtt | nested | 8800 B |") {
		t.Errorf("mqtt nested row missing:\n%s", report)
	}
}

// Two run labels at one size of one group are two answers to one question. The
// renderer must not pick one silently (the ratio base would be whichever the
// sort put first): it names the labels and withholds the group's ratios, while
// groups without a conflict render as before.
func TestRenderSizeAxisRefusesTwoRunSetsAtOneSize(t *testing.T) {
	results := []Result{
		sizeRun("mongo-kafka-c2b-8.8k", 8800, "", BackendMongo, 2*time.Millisecond, 10*time.Millisecond),
		sizeRun("mongo-kafka-c2a-8.8k", 8800, "", BackendMongo, 4*time.Millisecond, 20*time.Millisecond),
		sizeRun("mongo-kafka-c2b-200k", 200000, "", BackendMongo, 45*time.Millisecond, 175*time.Millisecond),
		sizeRun("postgres-kafka-nested-8.8k", 8800, "nested", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-nested-200k", 200000, "nested", BackendPostgres, 45*time.Millisecond, 50*time.Millisecond),
	}
	aggs := AggregateLatency(results)

	conflicts := sizeAxisConflicts(aggs)
	if len(conflicts) != 1 {
		t.Fatalf("sizeAxisConflicts = %q, want exactly one conflict", conflicts)
	}
	for _, label := range []string{"mongo-kafka-c2a-8.8k", "mongo-kafka-c2b-8.8k", "8800 B"} {
		if !strings.Contains(conflicts[0], label) {
			t.Errorf("conflict %q does not name %q", conflicts[0], label)
		}
	}

	report := renderSizeAxis(aggs)
	if !strings.Contains(report, "Not curated") || !strings.Contains(report, "mongo-kafka-c2a-8.8k") {
		t.Errorf("report does not flag the conflict:\n%s", report)
	}
	if !strings.Contains(report, "| mongodb | kafka | top-level | 200000 B | 45.0 ms | 175.0 ms | n/a | n/a |") {
		t.Errorf("the conflicting group must withhold its ratios:\n%s", report)
	}
	if !strings.Contains(report, "| postgresql | kafka | nested | 200000 B | 45.0 ms | 50.0 ms | 22.50× | 10.00× |") {
		t.Errorf("a group without a conflict must render as before:\n%s", report)
	}
}

// A curated set without duplicates has no conflict.
func TestSizeAxisConflictsEmptyWithoutDuplicates(t *testing.T) {
	results := []Result{
		sizeRun("postgres-kafka-nested-8.8k", 8800, "nested", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
		sizeRun("postgres-kafka-nested-200k", 200000, "nested", BackendPostgres, 45*time.Millisecond, 50*time.Millisecond),
		sizeRun("postgres-kafka-8.8k", 8800, "", BackendPostgres, 2*time.Millisecond, 5*time.Millisecond),
	}
	if got := SizeAxisConflicts(results); len(got) != 0 {
		t.Errorf("SizeAxisConflicts = %q, want none", got)
	}
	if report := renderSizeAxis(AggregateLatency(results)); strings.Contains(report, "Not curated") {
		t.Errorf("conflict-free report flags a conflict:\n%s", report)
	}
}

// renderSizeRatio's reference is the group's smallest size. When that row's
// cell is absent (a group whose smallest run never measured the adapter at the
// given concurrency), the ratio is not computable and must say so rather than
// divide by the zero spread.
func TestRenderSizeRatioSaysNAWhenTheReferenceCellIsMissing(t *testing.T) {
	if got := renderSizeRatio(Spread{Median: 25}, Spread{}); got != "n/a" {
		t.Errorf("renderSizeRatio over a missing reference = %q, want n/a", got)
	}
}
