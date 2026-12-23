package forge

import "testing"

func TestDefaultGateIgnoresUnrelatedEvents(t *testing.T) {
	runs := runsResponse{WorkflowRuns: []workflowRun{
		{ID: 1, Event: "push", CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "build", Status: "failure"},
		{ID: 2, Event: "workflow_dispatch", CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 2, WorkflowID: "build", Status: "success"},
	}}
	c := newRunStatusDualEndpointClient(t, runs, tasksResponse{})
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "failure" {
		t.Fatalf("expected failed staging push, got %q, %v", got, err)
	}
}

func TestLegacyGateLatestTasksPerWorkflow(t *testing.T) {
	for _, tc := range []struct {
		name, workflow, event, status, want string
		number                              int
	}{
		{"independent failure", "test", "push", "failure", "failure", 8},
		{"independent pending", "test", "push", "running", "running", 8},
		{"empty task status", "lint", "push", "", "", 9},
		{"unrelated event", "lint", "pull_request", "failure", "success", 10},
		{"older failure", "lint", "push", "failure", "success", 8},
		{"unknown failure cannot split", "test", "", "failure", "", 8},
		{"unknown run blocks older success", "lint", "", "success", "", 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{
				{HeadSHA: "sha", HeadBranch: "stage", RunNumber: 9, WorkflowID: "lint", Event: "push", Status: "success"},
				{HeadSHA: "sha", HeadBranch: "stage", RunNumber: tc.number, WorkflowID: tc.workflow, Event: tc.event, Status: tc.status},
			}})
			if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != tc.want {
				t.Fatalf("got %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}
