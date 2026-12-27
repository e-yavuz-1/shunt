package forge

import "testing"

func TestGateRejectsChangingCountAvailability(t *testing.T) {
	total := 2
	for _, counts := range [][2]*int{{&total, nil}, {nil, &total}} {
		c := newRunStatusPagedDualEndpointClient(t, []runsResponse{
			{TotalCount: counts[0], WorkflowRuns: []workflowRun{{CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "ci", Status: "success"}}},
			{TotalCount: counts[1], WorkflowRuns: []workflowRun{{CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 2, WorkflowID: "lint", Status: "success"}}},
			{WorkflowRuns: []workflowRun{{CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 3, WorkflowID: "ci", Status: "failure"}}},
		}, tasksResponse{})
		if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil {
			t.Errorf("accepted inconsistent pagination, status %q", got)
		}
	}
}

func TestGateRejectsContradictoryRunAttempts(t *testing.T) {
	green := workflowRun{ID: 7, CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 4, Attempt: 1, WorkflowID: "ci", Event: "push", Status: "success"}
	failed := green
	failed.IndexInRepo, failed.Attempt, failed.Status = 3, 2, "failure"
	other := green
	other.WorkflowID, other.Attempt = "build", 2
	changed := failed
	changed.CommitSHA = "other"
	for _, row := range []workflowRun{failed, other, changed} {
		for _, pair := range [][]workflowRun{{row, green}, {green, row}} {
			c := newRunStatusDualEndpointClient(t, runsResponse{WorkflowRuns: pair}, tasksResponse{})
			if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil && got == "success" {
				t.Errorf("accepted contradictory run attempts %+v", pair)
			}
		}
	}
}

func TestGateRejectsContradictoryTaskFields(t *testing.T) {
	task := workflowTask{HeadSHA: "tip", HeadBranch: "stage", RunNumber: 4, WorkflowID: "ci", Event: "push", Status: "success"}
	head, branch, number, result := task, task, task, task
	head.CommitSHA, branch.PrettyRef, number.IndexInRepo = "other", "other", 3
	result.Conclusion = "failure"
	for _, row := range []workflowTask{head, branch, number, result} {
		c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{row}})
		if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil && got == "success" {
			t.Errorf("accepted contradictory task %+v", row)
		}
	}
}

func TestGateChecksCountOnEmptyFinalPage(t *testing.T) {
	zero := 0
	c := newRunStatusPagedDualEndpointClient(t, []runsResponse{
		{WorkflowRuns: []workflowRun{{CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "ci", Status: "success"}}},
		{WorkflowRuns: []workflowRun{}, TotalCount: &zero},
	}, tasksResponse{})
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil {
		t.Errorf("accepted zero total after one run, status %q", got)
	}
}

func TestFailedRunDoesNotLinkToUnrelatedTask(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{{CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 4, WorkflowID: "ci", Status: "failure"}}},
		tasksResponse{WorkflowRuns: []workflowTask{{HeadSHA: "tip", HeadBranch: "stage", RunNumber: 5, WorkflowID: "lint", Status: "success", HTMLURL: "passed"}}},
	)
	if got, err := c.RunTargetURL(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "" {
		t.Errorf("target = %q, %v, want no link", got, err)
	}
}
