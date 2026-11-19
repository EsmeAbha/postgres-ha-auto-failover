//go:build linux

package chaos

import "testing"

func TestScenarioOrderMatchesScenarios(t *testing.T) {
	s := Scenarios()
	if len(s) != len(ScenarioOrder) {
		t.Fatalf("%d scenarios, %d in ScenarioOrder", len(s), len(ScenarioOrder))
	}
	for i := range s {
		if s[i].Name != ScenarioOrder[i] {
			t.Fatalf("position %d: %s vs %s", i, s[i].Name, ScenarioOrder[i])
		}
	}
}
