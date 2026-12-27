package forge

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestTasksIgnoreOlderAttempts(t *testing.T) {
	var payload tasksResponse
	if err := json.Unmarshal([]byte(`{"workflow_runs":[
		{"head_sha":"tip","head_branch":"stage","workflow_id":"ci","run_number":2,"run_attempt":1,"status":"success"},
		{"head_sha":"tip","head_branch":"stage","workflow_id":"ci","run_number":2,"run_attempt":2,"status":"skipped"}
	]}`), &payload); err != nil {
		t.Fatal(err)
	}
	c := newRunStatusTestClient(t, payload)
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "" {
		t.Fatalf("gate = %q, %v, want no verdict", got, err)
	}
}

func TestGateShortPages(t *testing.T) {
	const first = `{"workflow_runs":[{"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"workflow_id":"ci","status":"success"}]}`
	for _, mode := range []string{"no count", "header", "ignored filter", "unfiltered without count", "repeat", "missing next", "missing page"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("head_sha") != "tip" {
					t.Error("expected a head-scoped query on every page")
				}
				if mode == "header" || mode == "ignored filter" {
					w.Header().Set("X-Total-Count", "2")
				}
				switch r.URL.Query().Get("page") {
				case "1":
					if mode == "ignored filter" || mode == "unfiltered without count" {
						fmt.Fprint(w, `{"workflow_runs":[{"commit_sha":"other","prettyref":"stage","index_in_repo":3,"workflow_id":"build","status":"success"}]}`)
						return
					}
					if mode == "missing next" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
					}
					fmt.Fprint(w, first)
				case "2":
					switch mode {
					case "missing page":
						http.NotFound(w, r)
					case "repeat":
						fmt.Fprint(w, first)
					case "missing next":
						fmt.Fprint(w, `{"workflow_runs":[]}`)
					default:
						fmt.Fprint(w, `{"workflow_runs":[{"commit_sha":"tip","prettyref":"stage","index_in_repo":2,"workflow_id":"build","status":"failure"}]}`)
					}
				default:
					if (mode != "no count" && mode != "unfiltered without count") || r.URL.Query().Get("page") != "3" {
						t.Error("unexpected page")
					}
					fmt.Fprint(w, `{"workflow_runs":[]}`)
				}
			}))
			defer srv.Close()
			got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage")
			if mode == "repeat" || mode == "missing next" || mode == "missing page" {
				if err == nil || errors.Is(err, ErrNotFound) {
					t.Errorf("accepted invalid page: %q", got)
				}
			} else if err != nil || got != "failure" {
				t.Errorf("gate = %q, %v, want failure", got, err)
			}
		})
	}
}

func TestIncompleteRunOnAnotherHead(t *testing.T) {
	for _, head := range []string{"other", "tip"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "2" {
				fmt.Fprint(w, `{"total_count":0,"workflow_runs":[]}`)
				return
			}
			fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[
				{"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"workflow_id":"ci","status":"success"},
				{"id":2,"head_sha":%q,"head_branch":"stage","run_number":2,"event":"push"}
			]}`, head)
		}))
		got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage")
		srv.Close()
		if head == "other" && (err != nil || got != "success") || head == "tip" && got == "success" {
			t.Errorf("incomplete run on %s: gate = %q, %v", head, got, err)
		}
	}
}

func TestTaskURLFollowsLatestPushAttempt(t *testing.T) {
	c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", Event: "push", RunNumber: 2, Attempt: 1, Status: "success", HTMLURL: "old"},
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", Event: "push", RunNumber: 2, Attempt: 2, Status: "failure", TargetURL: "latest"},
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", Event: "schedule", RunNumber: 3, Status: "success", HTMLURL: "scheduled"},
	}})
	if got, err := c.RunTargetURL(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "latest" {
		t.Errorf("URL = %q, %v, want latest push attempt", got, err)
	}
}

func TestGateRequiresCompleteRunEvidence(t *testing.T) {
	const green = `{"id":1,"index_in_repo":1,"workflow_id":"gate","commit_sha":"tip","prettyref":"stage","status":"success"}`
	const missing = `{"id":2,"index_in_repo":2,"workflow_id":"gate","commit_sha":"tip","status":"failure"}`
	const other = `{"id":3,"index_in_repo":3,"workflow_id":"build","commit_sha":"x","prettyref":"b","status":"success"}`
	for _, mode := range []string{"missing ref", "null", "overlap", "filtered"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch mode {
				case "filtered":
					if r.URL.Query().Get("head_sha") != "tip" {
						t.Error("missing head filter")
					}
					switch r.URL.Query().Get("page") {
					case "1":
						fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[%s]}`, green)
					case "2":
						fmt.Fprint(w, `{"total_count":1,"workflow_runs":[]}`)
					default:
						t.Error("read past the empty page")
					}
				case "overlap":
					if r.URL.Query().Get("page") == "1" {
						fmt.Fprintf(w, `{"total_count":4,"workflow_runs":[%s,%s]}`, green, other)
					} else {
						fmt.Fprintf(w, `{"total_count":4,"workflow_runs":[%s,{"id":4,"index_in_repo":4,"commit_sha":"y","prettyref":"b"}]}`, other)
					}
				default:
					row := missing
					if mode == "null" {
						row = "null"
					}
					fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[%s,%s]}`, green, row)
				}
			}))
			defer srv.Close()
			got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage")
			if (got == "success" && err == nil) != (mode == "filtered") {
				t.Fatalf("gate = %q, %v", got, err)
			}
		})
	}
}

func TestTasksRejectMixedWorkflowIdentity(t *testing.T) {
	old := workflowTask{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 7, Status: "success"}
	newer := workflowTask{HeadSHA: "tip", HeadBranch: "stage", RunNumber: 8, Status: "skipped"}
	for _, tasks := range [][]workflowTask{{old, newer}, {newer, old}} {
		c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: tasks})
		if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "" {
			t.Fatalf("mixed workflow identity = %q, %v", got, err)
		}
	}
}

func TestTaskPageBoundaryWithinRun(t *testing.T) {
	job := workflowTask{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 7, Status: "success", HTMLURL: "runs/7/jobs/1"}
	first := tasksResponse{WorkflowRuns: []workflowTask{job}}
	job.HTMLURL = "runs/7/jobs/2"
	second := tasksResponse{WorkflowRuns: []workflowTask{job}}
	c := newRunStatusPagedTestClient(t, first, second)
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "success" {
		t.Fatalf("distinct tasks = %q, %v", got, err)
	}
	c = newRunStatusPagedTestClient(t, first, first)
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || got == "success" {
		t.Fatalf("repeated task = %q, %v", got, err)
	}
}

func TestRunURLIdentifiesFailedWorkflow(t *testing.T) {
	runs := runsResponse{WorkflowRuns: []workflowRun{
		{CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 8, Status: "failure", HTMLURL: "failed"},
		{CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "lint", IndexInRepo: 9, Status: "success", HTMLURL: "passed"},
	}}
	tasks := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 8, Status: "failure", HTMLURL: "failed"},
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "lint", RunNumber: 9, Status: "success", HTMLURL: "passed"},
	}}
	for _, c := range []*Client{newRunStatusDualEndpointClient(t, runs, tasks), newRunStatusTestClient(t, tasks)} {
		if got, err := c.RunTargetURL(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "failed" {
			t.Errorf("URL = %q, %v, want failed workflow", got, err)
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
	head, branch, number := task, task, task
	head.CommitSHA, branch.PrettyRef, number.IndexInRepo = "other", "other", 3
	for _, row := range []workflowTask{head, branch, number} {
		c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{row}})
		if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil && got == "success" {
			t.Errorf("accepted contradictory task %+v", row)
		}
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
