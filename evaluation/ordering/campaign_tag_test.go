package ordering

import (
	"os"
	"regexp"
	"testing"
)

// The campaign tag is named twice: as the default of CAMPAIGN_TAG in
// campaign-env.sh and in the runbook's header. A run that follows the runbook
// without exporting CAMPAIGN_TAG uses the script's default, so the two must
// name the same tag.
func TestCampaignTagDefaultMatchesRunbook(t *testing.T) {
	script, err := os.ReadFile("../compose/campaign-env.sh")
	if err != nil {
		t.Fatalf("read campaign-env.sh: %v", err)
	}
	runbook, err := os.ReadFile("../docs/campaign-runbook.md")
	if err != nil {
		t.Fatalf("read campaign-runbook.md: %v", err)
	}

	def := regexp.MustCompile(`(?m)^CAMPAIGN_TAG="\$\{CAMPAIGN_TAG:-([^}]+)\}"$`).FindSubmatch(script)
	if def == nil {
		t.Fatal("campaign-env.sh: no CAMPAIGN_TAG default found")
	}
	head := regexp.MustCompile("Run it from the commit tagged `([^`]+)`").FindSubmatch(runbook)
	if head == nil {
		t.Fatal("campaign-runbook.md: no \"Run it from the commit tagged\" line found")
	}
	if string(def[1]) != string(head[1]) {
		t.Errorf("campaign-env.sh defaults CAMPAIGN_TAG to %q, the runbook header names %q", def[1], head[1])
	}
}
