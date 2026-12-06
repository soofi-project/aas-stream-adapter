package builder

// aas-stream-adapter patch test: the read queries hand message_broker over as
// a JSON object built from a jsonb column. Upstream 1.1.6 decoded it into a
// sql.NullString, which encoding/json leaves invalid without an error, so the
// BasicEventElement lost its messageBroker on every read (REST included).

import (
	stdjson "encoding/json"
	"sync"
	"testing"

	"github.com/FriedJannik/aas-go-sdk/types"

	"github.com/eclipse-basyx/basyx-go-components/internal/common/model"
)

func beeRow(t *testing.T, value string) model.SubmodelElementRow {
	t.Helper()
	raw := stdjson.RawMessage(value)
	return model.SubmodelElementRow{Value: &raw}
}

const observedJSON = `{"type":"ModelReference","keys":[{"type":"Submodel","value":"urn:sm"}]}`

func TestBasicEventElementKeepsMessageBroker(t *testing.T) {
	row := beeRow(t, `{"direction":0,"state":0,"observed":`+observedJSON+
		`,"message_broker":{"type":"ModelReference","keys":[{"type":"Submodel","value":"urn:infra"},{"type":"SubmodelElementCollection","value":"Kafka"}]}}`)
	sme, err := buildBasicEventElement(row, map[int64]*ReferenceBuilder{}, &sync.RWMutex{})
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	broker := sme.(types.IBasicEventElement).MessageBroker()
	if broker == nil {
		t.Fatal("messageBroker dropped")
	}
	keys := broker.Keys()
	if broker.Type() != types.ReferenceTypesModelReference || len(keys) != 2 ||
		keys[0].Value() != "urn:infra" || keys[1].Type() != types.KeyTypesSubmodelElementCollection || keys[1].Value() != "Kafka" {
		t.Fatalf("messageBroker = %v %v, want ModelReference [Submodel urn:infra, SubmodelElementCollection Kafka]", broker.Type(), keys)
	}
}

func TestBasicEventElementWithoutMessageBroker(t *testing.T) {
	for name, value := range map[string]string{
		"null":   `{"direction":0,"state":0,"observed":` + observedJSON + `,"message_broker":null}`,
		"absent": `{"direction":0,"state":0,"observed":` + observedJSON + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			sme, err := buildBasicEventElement(beeRow(t, value), map[int64]*ReferenceBuilder{}, &sync.RWMutex{})
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if b := sme.(types.IBasicEventElement).MessageBroker(); b != nil {
				t.Fatalf("messageBroker = %v, want none", b)
			}
		})
	}
}
