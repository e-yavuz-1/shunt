package forge

import "testing"

func TestDefaultGateRejectsRepeatedRunPage(t *testing.T) {
	page := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 1, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "build", Status: "success"},
	}}
	c := newRunStatusPagedDualEndpointClient(t, []runsResponse{page, page}, tasksResponse{})
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err == nil || got != "" {
		t.Fatalf("duplicate run counted as a complete list: status=%q err=%v", got, err)
	}
}
