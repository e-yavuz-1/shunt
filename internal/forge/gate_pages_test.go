package forge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGateReadsShortPagesWithReportedTotal(t *testing.T) {
	first := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 1, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "build", Status: "success"},
	}}
	second := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 2, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 2, WorkflowID: "build", Status: "failure"},
	}}
	c := newRunStatusPagedDualEndpointClient(t, []runsResponse{first, second}, tasksResponse{})
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "failure" {
		t.Errorf("later failure: status=%q err=%v", got, err)
	}
	for _, last := range []runsResponse{{}, {TotalCount: 1, WorkflowRuns: second.WorkflowRuns}} {
		c := newRunStatusPagedDualEndpointClient(t, []runsResponse{first, last}, tasksResponse{})
		if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err == nil || got == "success" {
			t.Errorf("incomplete run list: status=%q err=%v", got, err)
		}
	}
}

func TestTaskFallbackReadsReportedTotal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		status := "success"
		if r.URL.Query().Get("page") == "2" {
			status = "failure"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"total_count": 2, "workflow_runs": []workflowTask{
			{HeadSHA: "sha", HeadBranch: "stage", RunNumber: 1, WorkflowID: "build", Status: status},
		}})
	}))
	defer srv.Close()
	if got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "failure" {
		t.Errorf("later failed task: status=%q err=%v", got, err)
	}
}

func TestMissingLaterRunPageDoesNotFallBackToTasks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "2" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/v1/repos/o/r/actions/runs" {
			t.Error("unexpected fallback to tasks")
		}
		_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
			{ID: 1, CommitSHA: "sha", PrettyRef: "stage", IndexInRepo: 1, WorkflowID: "build", Status: "success"},
		}})
	}))
	defer srv.Close()
	if got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "sha", "stage"); err == nil || got == "success" {
		t.Fatalf("missing page: status=%q err=%v", got, err)
	}
}
