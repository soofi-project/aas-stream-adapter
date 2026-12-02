package nats

import "testing"

// natsSubjectCases pairs a subject with whether JetStream accepts a publish on
// it. The integration test checks the same table against a real server.
var natsSubjectCases = []struct {
	subject string
	ok      bool
}{
	{"plant.line1", true},
	{"plant/line1", true},
	{"ünicode.topic", true},
	{"plant line1", false},
	{"plant\tline1", false},
	{"a..b", false},
	{".lead", false},
	{"trail.", false},
}

func TestValidateTopic(t *testing.T) {
	if err := ValidateTopic(""); err == nil {
		t.Error(`ValidateTopic("") = nil, want an error`)
	}
	for _, c := range natsSubjectCases {
		if err := ValidateTopic(c.subject); (err == nil) != c.ok {
			t.Errorf("ValidateTopic(%q) = %v, want ok=%v", c.subject, err, c.ok)
		}
	}
}
