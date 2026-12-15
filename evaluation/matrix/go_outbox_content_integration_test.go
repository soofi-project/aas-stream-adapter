//go:build integration

package matrix

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// TestGoOutboxEventContent records what BaSyx Go v1.1.6's event outbox puts
// into its events for each kind of change, on one PostgreSQL stack with the
// outbox as shipped (CloudEvents to Kafka, history mode at its default).
//
// The evaluation claims the outbox names only the changed shell or submodel, not
// what changed in it. G1/G2 of TestSemanticsDivergenceGoOutbox measured that
// for value PATCHes only; this test covers the other repository operations.
// Every case writes a value that occurs nowhere else (contentMarker), so an
// event carrying the changed content would contain it, and checks the whole
// record (key, CloudEvent attributes and data) for the changed element's
// idShort path and its last segment as well. Deletes write no marker, so the
// marker column is n/a for them.
//
// A case whose operation yields no outbox event, or whose event carries the
// marker or the path, fails with the observation: that is a result, not a
// harness bug, and refutes the claim for that operation.
//
// The run writes its evidence to GO_OUTBOX_CONTENT_REPORT_OUT if set.
func TestGoOutboxEventContent(t *testing.T) {
	ctx := context.Background()
	in := startPostgresInfra(ctx, t, withGoOutboxKafka())
	api := NewBasyxAPI(in.basyxURL)

	// The outbox is live once a seed's event arrives; the gate of the
	// divergence test also pins one event per ordinary PATCH.
	assertGoOutboxOneEventPerPatch(ctx, t, api, in)

	var rows []outboxContentRow
	for _, c := range goOutboxContentCases {
		c := c
		t.Run(c.id+"_"+c.name, func(t *testing.T) {
			// Appended even when the case aborts, so the report still shows it.
			row := outboxContentRow{c: c, aborted: true}
			defer func() { rows = append(rows, row) }()
			runGoOutboxContentCase(ctx, t, api, in, c, &row)
			row.aborted = false
			if row.events == 0 {
				t.Errorf("%s %s: no outbox event about %s — the operation is not reported at all",
					c.id, c.name, row.entity)
			}
			if row.carriesMarker || row.carriesPath {
				t.Errorf("%s %s: outbox event carries the change (marker=%v, path=%v): %s",
					c.id, c.name, row.carriesMarker, row.carriesPath, row.sample)
			}
		})
	}
	if len(rows) != len(goOutboxContentCases) {
		t.Logf("only %d of %d cases ran (-run filter); skipping the report", len(rows), len(goOutboxContentCases))
		return
	}
	report := renderGoOutboxContentReport(rows)
	t.Logf("\n%s", report)
	if out := os.Getenv("GO_OUTBOX_CONTENT_REPORT_OUT"); out != "" {
		if err := os.WriteFile(out, []byte(report), 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
		t.Logf("report written: %s", out)
	}
}

type goOutboxContentCase struct {
	id, name, mutation string
	// shell marks a case about an AAS shell rather than a submodel.
	shell bool
	// path is the idShort path of the changed element, empty for whole
	// entities. The record must contain neither the path nor its last segment.
	path string
	// noMarker marks a case whose mutation writes no value (a delete).
	noMarker bool
	// apply runs the mutation; marker is the case's unique content value.
	apply func(api *BasyxAPI, entityID, marker string) error
}

var goOutboxContentCases = []goOutboxContentCase{
	{id: "O1", name: "ValuePatchTopLevel", mutation: "PATCH .../Prop1/$value", path: "Prop1",
		apply: func(api *BasyxAPI, id, m string) error { return api.PatchElementValue(id, m, "Prop1") }},
	{id: "O2", name: "ValuePatchNested", mutation: "PATCH .../Container.Inner/$value", path: "Container.Inner",
		apply: func(api *BasyxAPI, id, m string) error { return api.PatchElementValue(id, m, "Container", "Inner") }},
	{id: "O3", name: "ElementPost", mutation: "POST .../submodel-elements (new Property AddedProbe)", path: "AddedProbe",
		apply: func(api *BasyxAPI, id, m string) error {
			return api.CreateElement(id, contentProperty("AddedProbe", m))
		}},
	{id: "O4", name: "ElementPut", mutation: "PUT .../submodel-elements/Prop1", path: "Prop1",
		apply: func(api *BasyxAPI, id, m string) error {
			return api.PutElement(id, contentProperty("Prop1", m), "Prop1")
		}},
	{id: "O5", name: "ElementDelete", mutation: "DELETE .../submodel-elements/Prop1", path: "Prop1", noMarker: true,
		apply: func(api *BasyxAPI, id, _ string) error { return api.DeleteElement(id, "Prop1") }},
	{id: "O6", name: "SubmodelPut", mutation: "PUT /submodels/{id} (Prop1 changed)", path: "Prop1",
		apply: func(api *BasyxAPI, id, m string) error {
			sm := contentSubmodel(id, m)
			return api.putEntity("/submodels/"+encodeID(id), sm)
		}},
	{id: "O7", name: "SubmodelDelete", mutation: "DELETE /submodels/{id}", noMarker: true,
		apply: func(api *BasyxAPI, id, _ string) error { return api.DeleteSubmodel(id) }},
	{id: "O8", name: "ShellPut", mutation: "PUT /shells/{id} (idShort changed)", shell: true,
		apply: func(api *BasyxAPI, id, m string) error {
			return api.putEntity("/shells/"+encodeID(id), contentShell(id, m))
		}},
	{id: "O9", name: "ShellDelete", mutation: "DELETE /shells/{id}", shell: true, noMarker: true,
		apply: func(api *BasyxAPI, id, _ string) error { return api.DeleteShell(id) }},
}

type outboxContentRow struct {
	c             goOutboxContentCase
	entity        string
	aborted       bool // the case stopped before it could count (see the test log)
	seedEvents    int
	events        int
	types         []string
	attrs         []string
	dataKeys      []string
	carriesMarker bool
	carriesPath   bool
	sample        string
}

func runGoOutboxContentCase(ctx context.Context, t *testing.T, api *BasyxAPI, in pgInfra, c goOutboxContentCase, row *outboxContentRow) {
	t.Helper()
	nanos := time.Now().UnixNano()
	// The marker is an idShort-safe token so O8 can use it as the new idShort.
	marker := fmt.Sprintf("ContentMarker%s%d", c.id, nanos)

	var entity string
	if c.shell {
		entity = fmt.Sprintf("https://example.com/aas/outbox-content-%s-%d", c.id, nanos)
		if err := api.CreateShell(contentShell(entity, "SeedShell")); err != nil {
			t.Fatalf("%s: seed shell: %v", c.id, err)
		}
	} else {
		entity = fmt.Sprintf("https://example.com/sm/outbox-content-%s-%d", c.id, nanos)
		if err := api.CreateSubmodel(contentSubmodel(entity, "initial")); err != nil {
			t.Fatalf("%s: seed submodel: %v", c.id, err)
		}
	}
	row.entity = entity
	// A barrier submodel, not an event about the entity, closes the seed:
	// matching an event would presume how the outbox names a shell, which is
	// part of what is measured. The seed's events are counted as an
	// observation instead.
	seed := outboxRecordsAbout(outboxBarrier(ctx, t, api, in, c.id+"-seed", nanos), entity)
	before := MaxOffset(seed)
	row.seedEvents = len(seed)

	if err := c.apply(api, entity, marker); err != nil {
		t.Fatalf("%s: mutation %s: %v", c.id, c.mutation, err)
	}

	all := outboxBarrier(ctx, t, api, in, c.id, nanos)

	keys := map[string]bool{}
	types := map[string]bool{}
	attrs := map[string]bool{}
	leaf := c.path
	if i := strings.LastIndexAny(leaf, "./"); i >= 0 {
		leaf = leaf[i+1:]
	}
	for _, m := range outboxRecordsAbout(all, entity) {
		if m.Offset <= before {
			continue
		}
		row.events++
		typ, data, top := cloudEventParts(m)
		types[typ] = true
		for k := range data {
			keys[k] = true
		}
		for _, k := range top {
			attrs[k] = true
		}
		// The whole record, key included: a path in a CloudEvent attribute
		// (subject, an extension) or in the key counts as carried too. The
		// entity ids contain neither the paths nor the marker.
		record := string(m.Key) + "\n" + string(m.Value)
		if !c.noMarker && strings.Contains(record, marker) {
			row.carriesMarker = true
		}
		if c.path != "" && (strings.Contains(record, c.path) || strings.Contains(record, leaf)) {
			row.carriesPath = true
		}
		if row.sample == "" {
			row.sample = string(m.Value)
		}
	}
	row.types = sortedKeys(types)
	row.attrs = sortedKeys(attrs)
	row.dataKeys = sortedKeys(keys)
}

// outboxBarrier creates a submodel of its own, waits for its event and for an
// empty outbox table, and returns the whole topic, as the divergence test's
// barrier does: by then every event enqueued before the barrier has been
// published.
func outboxBarrier(ctx context.Context, t *testing.T, api *BasyxAPI, in pgInfra, tag string, nanos int64) []kafka.Message {
	t.Helper()
	barrierID := fmt.Sprintf("https://example.com/sm/outbox-content-barrier-%s-%d", tag, nanos)
	if err := api.CreateSubmodel(seedSubmodel(barrierID, "barrier")); err != nil {
		t.Fatalf("%s: barrier: %v", tag, err)
	}
	waitForOutboxEventAbout(ctx, t, in, barrierID, 60*time.Second)
	waitForOutboxDrained(ctx, t, in, 60*time.Second)
	return drainGoOutboxCountingTopic(ctx, t, in, goOutboxTopic, barrierID, tag, "outbox")
}

// outboxRecordsAbout keeps the records whose key or value names entityID,
// plainly or base64url-encoded (the form the REST paths use), so an event that
// names the entity only encoded is not counted as missing.
func outboxRecordsAbout(msgs []kafka.Message, entityID string) []kafka.Message {
	enc := base64.RawURLEncoding.EncodeToString([]byte(entityID))
	var out []kafka.Message
	for _, m := range msgs {
		k, v := string(m.Key), string(m.Value)
		if strings.Contains(k, entityID) || strings.Contains(v, entityID) ||
			strings.Contains(k, enc) || strings.Contains(v, enc) {
			out = append(out, m)
		}
	}
	return out
}

// cloudEventParts reads a structured-mode CloudEvent (the outbox's
// application/cloudevents+json): its type, its data, and the names of all its
// top-level attributes. A body that is not one yields an empty type, which the
// report shows rather than hides.
func cloudEventParts(m kafka.Message) (string, map[string]any, []string) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(m.Value, &top); err != nil {
		return "", nil, nil
	}
	var typ string
	_ = json.Unmarshal(top["type"], &typ)
	var data map[string]any
	_ = json.Unmarshal(top["data"], &data)
	names := make([]string, 0, len(top))
	for k := range top {
		names = append(names, k)
	}
	sort.Strings(names)
	return typ, data, names
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func contentProperty(idShort, value string) map[string]any {
	return map[string]any{"modelType": "Property", "idShort": idShort, "valueType": "xs:string", "value": value}
}

// contentSubmodel is the seed of every submodel case: a top-level property and
// one nested in a collection, so O2 has a path below the top level.
func contentSubmodel(id, prop1 string) map[string]any {
	return map[string]any{
		"modelType": "Submodel",
		"id":        id,
		"idShort":   "OutboxContentSubmodel",
		"submodelElements": []map[string]any{
			contentProperty("Prop1", prop1),
			{"modelType": "SubmodelElementCollection", "idShort": "Container",
				"value": []map[string]any{contentProperty("Inner", "inner-initial")}},
		},
	}
}

func contentShell(id, idShort string) map[string]any {
	return map[string]any{
		"modelType": "AssetAdministrationShell",
		"id":        id,
		"idShort":   idShort,
		"assetInformation": map[string]any{
			"assetKind":     "Instance",
			"globalAssetId": id + "/asset",
		},
	}
}

// putEntity replaces a shell or submodel at path.
func (a *BasyxAPI) putEntity(path string, entity any) error {
	resp, err := a.doJSON(http.MethodPut, path, entity)
	if err != nil {
		return err
	}
	return checkStatus(resp, http.StatusOK, http.StatusNoContent)
}

func renderGoOutboxContentReport(rows []outboxContentRow) string {
	var b strings.Builder
	b.WriteString("# BaSyx Go outbox: event content per kind of change (generated)\n\n")
	b.WriteString("Generated by `TestGoOutboxEventContent` (`evaluation/matrix/`). ")
	fmt.Fprintf(&b, "BaSyx Go %s, outbox as in `withGoOutboxKafka` (CloudEvents, Kafka), history mode at its default. ", basyxGoVersion)
	b.WriteString("Each writing case writes a unique marker value. \"Marker\" says whether an event record (key, attributes or data) carried it, \"Path\" whether it carried the changed element's idShort path or its last segment. Deletes write no marker (n/a). \"Seed\" counts the events the entity's creation produced.\n\n")
	b.WriteString("| Case | Mutation | Seed | Events | Types | Attributes | Data keys | Marker | Path |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		path, marker := "n/a", "n/a"
		if r.c.path != "" {
			path = yesNo(r.carriesPath)
		}
		if !r.c.noMarker {
			marker = yesNo(r.carriesMarker)
		}
		id := r.c.id
		if r.aborted {
			id += " (aborted)"
		}
		fmt.Fprintf(&b, "| %s | `%s` | %d | %d | %s | %s | %s | %s | %s |\n",
			id, r.c.mutation, r.seedEvents, r.events, codeList(r.types), codeList(r.attrs), codeList(r.dataKeys), marker, path)
	}
	b.WriteString("\nOne raw event per case:\n\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "- %s: `%s`\n", r.c.id, strings.Join(strings.Fields(r.sample), " "))
	}
	return b.String()
}

func codeList(xs []string) string {
	if len(xs) == 0 {
		return "none"
	}
	out := make([]string, len(xs))
	for i, x := range xs {
		out[i] = "`" + x + "`"
	}
	return strings.Join(out, ", ")
}
