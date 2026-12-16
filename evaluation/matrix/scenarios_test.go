package matrix

import (
	"regexp"
	"testing"
)

var scenarioIDPattern = regexp.MustCompile(`^S[1-9]$`)

func TestScenarios_UniqueIDsMatchingPattern(t *testing.T) {
	seen := map[string]bool{}
	for _, s := range Scenarios {
		if !scenarioIDPattern.MatchString(s.ID) {
			t.Errorf("scenario ID %q does not match ^S[1-9]$", s.ID)
		}
		if seen[s.ID] {
			t.Errorf("duplicate scenario ID %q", s.ID)
		}
		seen[s.ID] = true
	}
	if len(seen) != 9 {
		t.Errorf("got %d distinct scenario IDs, want 9 (S1-S9)", len(seen))
	}
}

func TestScenarios_ExactlyOneRegistrationPerLevel(t *testing.T) {
	allLevels := []RegistrationLevel{R1ExactElement, R2DeepPath, R3ParentContainer, R4WholeSubmodel, R5Unregistered}
	for _, s := range Scenarios {
		counts := map[RegistrationLevel]int{}
		for _, reg := range s.Registrations {
			counts[reg.Level]++
		}
		for _, level := range allLevels {
			if counts[level] != 1 {
				t.Errorf("scenario %s: registration level %s appears %d times, want exactly 1", s.ID, level, counts[level])
			}
		}
	}
}

func TestScenarios_SeedAndMutateNonNil(t *testing.T) {
	for _, s := range Scenarios {
		if s.Seed == nil {
			t.Errorf("scenario %s: Seed is nil", s.ID)
		}
		if s.Mutate == nil {
			t.Errorf("scenario %s: Mutate is nil", s.ID)
		}
	}
}

func TestScenarios_GranularityEmptyIffAbsent(t *testing.T) {
	for _, s := range Scenarios {
		for _, reg := range s.Registrations {
			isEmpty := reg.Expected.Granularity == GranularityNone
			if reg.Expected.Present && isEmpty {
				t.Errorf("scenario %s reg %s: Present=true but Granularity is empty", s.ID, reg.Level)
			}
			if !reg.Expected.Present && !isEmpty {
				t.Errorf("scenario %s reg %s: Present=false but Granularity=%q (want empty)", s.ID, reg.Level, reg.Expected.Granularity)
			}
		}
	}
}

// S2 is the flagship of element granularity (#333): the leaf patched inside
// the container is reported at the leaf, so R2 matches it exactly. Before,
// both backends reported it at the container, and R2 matched as a
// descendant.
func TestScenarios_R2S2IsExactNative(t *testing.T) {
	for _, s := range Scenarios {
		if s.ID != "S2" {
			continue
		}
		for _, reg := range s.Registrations {
			if reg.Level != R2DeepPath {
				continue
			}
			if !reg.Expected.Present {
				t.Fatal("S2/R2: want Present=true")
			}
			if reg.Expected.Match != MatchExact {
				t.Errorf("S2/R2: Match = %q, want %q", reg.Expected.Match, MatchExact)
			}
			if reg.Expected.Granularity != GranularityNative {
				t.Errorf("S2/R2: Granularity = %q, want %q", reg.Expected.Granularity, GranularityNative)
			}
			return
		}
		t.Fatal("S2: no R2 registration found")
	}
}
