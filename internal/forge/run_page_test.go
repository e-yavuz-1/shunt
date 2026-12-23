package forge

import "testing"

func TestDefaultGateRejectsRepeatedRunPage(t *testing.T) {
	page := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 1, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "build", Status: "success"},
	}}
	for _, id := range []int64{1, 0} {
		page.WorkflowRuns[0].ID = id
		c := newRunStatusPagedDualEndpointClient(t, []runsResponse{page, page}, tasksResponse{})
		c.limiter = newTokenBucket(100, 100)
		if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err == nil || got != "" {
			t.Fatalf("duplicate run counted as a complete list: id=%d status=%q err=%v", id, got, err)
		}
	}
}
