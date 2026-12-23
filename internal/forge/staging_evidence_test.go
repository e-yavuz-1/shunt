package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSkippedPushIgnoresManualSuccess(t *testing.T) {
	runs := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 1, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 1, Event: "push", Status: "skipped"},
		{ID: 2, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 2, Event: "workflow_dispatch", Status: "success"},
	}}
	tasks := tasksResponse{TotalCount: 2, WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 1, Event: "push", Status: "skipped"},
		{HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 2, Event: "workflow_dispatch", Status: "success"},
	}}
	for name, c := range map[string]*Client{
		"runs":  newRunStatusDualEndpointClient(t, runs, tasksResponse{}),
		"tasks": newRunStatusTestClient(t, tasks),
	} {
		if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "" {
			t.Errorf("%s: got %q, %v, want pending", name, got, err)
		}
	}
}

func TestConflictingGateEventBlocksOlderSuccess(t *testing.T) {
	runs := []workflowRun{
		{CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 1, TriggerEvent: "push", Status: "success"},
		{CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 2, Event: "push", TriggerEvent: "workflow_dispatch", Status: "skipped"},
	}
	if got := aggregateMatchingRuns(runs, "sha", "stage"); got != "" {
		t.Fatalf("conflicting run event: %q", got)
	}
}

func TestNullPageCannotConfirmSchedule(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
			return
		}
		fmt.Fprint(w, "null")
	}))
	defer srv.Close()
	state, err := New(srv.URL, "").AutomergeState(t.Context(), "o", "r", 1)
	if err == nil || state.Scheduled {
		t.Fatalf("incomplete timeline: %+v, %v", state, err)
	}
}
