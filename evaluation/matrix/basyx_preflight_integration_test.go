//go:build integration

package matrix

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestBasyxJavaPreflight proves the pinned BaSyx Java image is wired the way
// every MongoDB cell assumes. go test runs the cells in file order, so this
// test gates nothing by itself: run it first and on its own before reading
// any MongoDB cell result (campaign-runbook.md, "Fixed environment").
//
// It checks that:
//
//   - a $value PATCH lands in the harness's MongoDB database and collection.
//     Since milestone-12 (Spring Boot 4) BaSyx reads spring.mongodb.*; with the
//     old SPRING_DATA_MONGODB_* variables it ignores the harness's MongoDB and
//     every write fails, which a cell would misread as an adapter defect.
//   - the stored document keeps the shape the adapter decodes: the submodel id
//     as _id, the element under submodelElements with its _class and value.
//   - the Kafka feature publishes an SME_UPDATED for the PATCH on
//     basyxEventTopic, with smElementPath and smElement.value where the
//     ordering extractor and the semantics cell read them. SM_CREATED from the
//     seed is keyed by the same submodel id, so any event about the submodel
//     would not prove the PATCH path. The raw record is logged, as the
//     verbatim sample of the envelope on the pinned version.
func TestBasyxJavaPreflight(t *testing.T) {
	ctx := context.Background()
	in := startInfra(ctx, t, withBasyxKafkaEventing())
	createKafkaTopic(t, in.brokers, basyxEventTopic)

	api := NewBasyxAPI(in.basyxURL)
	mc := connectMongo(ctx, t, in.mongoHostURI)

	id := fmt.Sprintf("https://example.com/sm/preflight-%d", time.Now().UnixNano())
	if err := api.CreateSubmodel(seedSubmodel(id, "before")); err != nil {
		t.Fatalf("preflight: create submodel: %v", err)
	}
	if err := api.PatchElementValue(id, "after", "Prop1"); err != nil {
		t.Fatalf("preflight: patch: %v", err)
	}

	var doc struct {
		ID               string `bson:"_id"`
		Class            string `bson:"_class"`
		SubmodelElements []struct {
			IDShort string `bson:"idShort"`
			Value   string `bson:"value"`
			Class   string `bson:"_class"`
		} `bson:"submodelElements"`
	}
	coll := mc.Database(basyxDB).Collection(basyxSMColl)
	if err := coll.FindOne(ctx, bson.M{"_id": id}).Decode(&doc); err != nil {
		t.Fatalf("preflight: submodel %s not in %s.%s: %v", id, basyxDB, basyxSMColl, err)
	}
	if !strings.HasSuffix(doc.Class, ".DefaultSubmodel") {
		t.Errorf("submodel _class = %q, want ...DefaultSubmodel", doc.Class)
	}
	if len(doc.SubmodelElements) != 1 {
		t.Fatalf("stored %d elements, want 1", len(doc.SubmodelElements))
	}
	el := doc.SubmodelElements[0]
	if el.IDShort != "Prop1" || el.Value != "after" {
		t.Errorf("stored element = %s:%q, want Prop1:\"after\"", el.IDShort, el.Value)
	}
	if !strings.HasSuffix(el.Class, ".DefaultProperty") {
		t.Errorf("element _class = %q, want ...DefaultProperty", el.Class)
	}

	var raw []byte
	eventually(t, 90*time.Second, func() error {
		var bad []byte
		for _, m := range MessagesAbout(drainKafkaMessages(ctx, in.brokers, basyxEventTopic, time.Second), id) {
			var evt struct {
				Type          string `json:"type"`
				ID            string `json:"id"`
				SMElementPath string `json:"smElementPath"`
				SMElement     struct {
					IDShort string `json:"idShort"`
					Value   string `json:"value"`
				} `json:"smElement"`
			}
			if json.Unmarshal(m.Value, &evt) != nil || evt.Type != "SME_UPDATED" {
				continue
			}
			if evt.ID != id || evt.SMElementPath != "Prop1" || evt.SMElement.IDShort != "Prop1" || evt.SMElement.Value != "after" {
				bad = m.Value
				continue
			}
			raw = m.Value
			return nil
		}
		if bad != nil {
			return fmt.Errorf("SME_UPDATED about %s with unexpected fields: %s", id, bad)
		}
		return fmt.Errorf("no SME_UPDATED about %s on %s yet", id, basyxEventTopic)
	})
	t.Logf("SME_UPDATED as published (key %q):\n%s", id, raw)
}
