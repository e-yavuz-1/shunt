package forge

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestScheduleShortTimelinePages(t *testing.T) {
	const scheduled = `[{"id":1,"type":"pull_scheduled_merge"}]`
	for _, tc := range []struct {
		name, second string
		wantError    bool
	}{
		{"withdrawn", `[{"id":2,"type":"pull_cancel_scheduled_merge"}]`, false},
		{"repeated", scheduled, true},
		{"missing", "null", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Query().Get("page") {
				case "1":
					_, _ = w.Write([]byte(scheduled))
				case "2":
					_, _ = w.Write([]byte(tc.second))
				default:
					_, _ = w.Write([]byte("[]"))
				}
			}))
			defer srv.Close()
			state, err := New(srv.URL, "test").AutomergeState(t.Context(), "o", "r", 1)
			if (err != nil) != tc.wantError || state.Scheduled {
				t.Fatalf("state=%+v err=%v", state, err)
			}
		})
	}
}

func TestIndependentTerminalOrder(t *testing.T) {
	for _, tc := range []struct{ first, second, want string }{
		{"failure", "cancelled", "cancelled"},
		{"cancelled", "failure", "cancelled"},
		{"cancelled", "error", "error"},
		{"error", "cancelled", "error"},
		{"failure", "error", "error"},
		{"error", "failure", "error"},
	} {
		tasks := tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "stage", RunNumber: 1, WorkflowID: "lint", Event: "push", Status: tc.first},
			{HeadSHA: "sha", HeadBranch: "stage", RunNumber: 2, WorkflowID: "build", Event: "push", Status: tc.second},
		}}
		c := newRunStatusTestClient(t, tasks)
		if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != tc.want {
			t.Errorf("tasks %+v got %q err=%v", tc, got, err)
		}
		runs := map[string]workflowRun{"lint": {Status: tc.first}, "build": {Status: tc.second}}
		if got := aggregateStatus(runs); got != tc.want {
			t.Errorf("runs %+v got %q", tc, got)
		}
	}
}
