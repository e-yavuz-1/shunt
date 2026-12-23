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

func TestAmbiguousStagingEvidence(t *testing.T) {
	run := workflowRun{ID: 1, IndexInRepo: 9, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Event: "push", Status: "success"}
	conflict := run
	conflict.ID, conflict.Status = 2, "failure"
	task := workflowTask{HeadSHA: "sha", HeadBranch: "stage", RunNumber: 9, Status: "success", Event: "push"}
	other := task
	other.RunNumber, other.Status = 8, "failure"
	page := tasksResponse{TotalCount: 2, WorkflowRuns: []workflowTask{task}}
	page.WorkflowRuns[0].WorkflowID = "ci"
	for name, c := range map[string]*Client{
		"duplicate index": newRunStatusDualEndpointClient(t, runsResponse{WorkflowRuns: []workflowRun{run, conflict}}, tasksResponse{}),
		"no workflow":     newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{other, task}}),
		"repeated task":   newRunStatusPagedTestClient(t, page, page),
	} {
		if got, _ := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); got != "" {
			t.Errorf("%s: got %q, want pending", name, got)
		}
	}
}

func TestUnrelatedBranchWithoutEvent(t *testing.T) {
	c := newRunStatusDualEndpointClient(t, runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 1, IndexInRepo: 1, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Event: "push", Status: "success"},
		{ID: 2, IndexInRepo: 2, CommitSHA: "sha", PrettyRef: "other", WorkflowID: "ci", Status: "success"},
	}}, tasksResponse{})
	c.cfg.Gate = &Gate{}
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "success" {
		t.Fatal(got, err)
	}
}

func TestDistinctLegacyTasksAcrossPages(t *testing.T) {
	page := func(name string) tasksResponse {
		return tasksResponse{TotalCount: 2, WorkflowRuns: []workflowTask{
			{Name: name, HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 1, Event: "push", Status: "success"},
		}}
	}
	c := newRunStatusPagedTestClient(t, page("build"), page("lint"))
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "success" {
		t.Fatal(got, err)
	}
}

func TestDuplicateTaskOnSinglePage(t *testing.T) {
	task := workflowTask{ID: 1, HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 1, Event: "push", Status: "success"}
	c := newRunStatusPagedTestClient(t, tasksResponse{TotalCount: 2, WorkflowRuns: []workflowTask{task, task}})
	if got, _ := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); got != "" {
		t.Fatalf("duplicate task produced %q", got)
	}
}
