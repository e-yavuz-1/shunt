package forge

import "testing"

func TestAcceptanceAttempts(t *testing.T) {
	a := workflowRun{ID: 1, WorkflowID: "build", CommitSHA: "tip", PrettyRef: "stage", Event: "push", Status: "success", IndexInRepo: 1, Attempt: 1}
	b := a
	b.Attempt, b.Status = 2, "failure"
	for _, runs := range [][]workflowRun{{a, b}, {b, a}} {
		if aggregateMatchingRuns(runs, "tip", "stage") == "success" {
			t.Error("accepted a failed retry")
		}
	}
}
