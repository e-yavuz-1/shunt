package forge

import "testing"

func TestTaskPageBoundaryWithSharedRunURL(t *testing.T) {
	job := workflowTask{
		HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 7,
		Status: "success", HTMLURL: "runs/7", TargetURL: "runs/7/jobs/1",
	}
	first := tasksResponse{WorkflowRuns: []workflowTask{job}}
	job.TargetURL = "runs/7/jobs/2"
	second := tasksResponse{WorkflowRuns: []workflowTask{job}}

	c := newRunStatusPagedTestClient(t, first, second)
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "success" {
		t.Errorf("distinct job targets = %q, %v, want success", got, err)
	}
	c = newRunStatusPagedTestClient(t, first, first)
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || got == "success" {
		t.Errorf("repeated job target = %q, %v, want overlap error", got, err)
	}
}
