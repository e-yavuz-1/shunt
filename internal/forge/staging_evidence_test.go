package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestUnrelatedSuccessCannotOverridePush(t *testing.T) {
	for _, tc := range []struct{ status, event string }{{"skipped", "workflow_dispatch"}, {"failure", ""}} {
		runs := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
			{ID: 1, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 1, Event: "push", Status: tc.status},
			{ID: 2, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 2, Event: tc.event, Status: "success"},
		}}
		tasks := tasksResponse{TotalCount: 2, WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 1, Event: "push", Status: tc.status},
			{HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 2, Event: tc.event, Status: "success"},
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

func TestRequiredGateConflictingEvents(t *testing.T) {
	for _, pair := range [][2]string{{"workflow_dispatch", "push"}, {"push", "workflow_dispatch"}} {
		runs := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
			{ID: 1, IndexInRepo: 1, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Event: "push", Status: "success"},
			{ID: 2, IndexInRepo: 2, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Event: pair[0], TriggerEvent: pair[1], Status: "failure"},
		}}
		c := newRunStatusDualEndpointClient(t, runs, tasksResponse{})
		c.cfg.Required, _ = ParseRequiredChecks("ci", "")
		if got, _ := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); got != "" {
			t.Errorf("event=%q trigger=%q: got %q, want pending", pair[0], pair[1], got)
		}
	}
}

func TestRunTargetURLUsesStagingPush(t *testing.T) {
	runs := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{ID: 1, IndexInRepo: 1, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Event: "push", HTMLURL: "push"},
		{ID: 2, IndexInRepo: 2, CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Event: "workflow_dispatch", HTMLURL: "manual"},
	}}
	tasks := tasksResponse{TotalCount: 3, WorkflowRuns: []workflowTask{
		{RunNumber: 2, HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", Event: "workflow_dispatch", HTMLURL: "manual"},
		{RunNumber: 1, HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", TriggerEvent: "pull_request", HTMLURL: "pr"},
		{RunNumber: 1, HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", Event: "push", TargetURL: "push"},
	}}
	for name, c := range map[string]*Client{
		"runs":  newRunStatusDualEndpointClient(t, runs, tasks),
		"tasks": newRunStatusTestClient(t, tasks),
	} {
		if got, err := c.RunTargetURL(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "push" {
			t.Errorf("%s: got %q, %v", name, got, err)
		}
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

func TestScheduleStopsAtCompleteTimeline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "1")
		if r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
			return
		}
		fmt.Fprint(w, "null")
	}))
	defer srv.Close()
	state, err := New(srv.URL, "").AutomergeState(t.Context(), "o", "r", 1)
	if err != nil || !state.Scheduled {
		t.Fatalf("complete timeline: %+v, %v", state, err)
	}
}

func TestTimelineDoesNotIgnoreNextLink(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "1")
		if r.URL.Query().Get("page") == "1" {
			w.Header().Set("Link", `<timeline?page=2>; rel="next"`)
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
			return
		}
		fmt.Fprint(w, `[{"id":2,"type":"pull_cancel_scheduled_merge"}]`)
	}))
	defer srv.Close()
	if state, _ := New(srv.URL, "").AutomergeState(t.Context(), "o", "r", 1); state.Scheduled {
		t.Fatal("accepted conflicting pagination evidence")
	}
}

func TestPreviousTimelineLinkWithNextInURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "2")
		if r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `[{"id":1,"type":"comment"}]`)
			return
		}
		w.Header().Set("Link", `<https://example.org/next-app?page=1>; rel="prev"`)
		fmt.Fprint(w, `[{"id":2,"type":"pull_scheduled_merge"}]`)
	}))
	defer srv.Close()
	if state, err := New(srv.URL, "").AutomergeState(t.Context(), "o", "next-app", 1); err != nil || !state.Scheduled {
		t.Fatal(state, err)
	}
}
