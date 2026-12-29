package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func aggregateMatchingRuns(runs []workflowRun, sha, branch string) string {
	status, _ := gateVerdict(latestRuns(runs, sha, branch))
	return status
}

func TestGiteaGateEvidence(t *testing.T) {
	const identity = `"id":7,"path":".gitea/workflows/check.yml","run_number":3,"head_branch":"stage","head_sha":"tip"`
	for _, tc := range []struct {
		fields string
		want   string
	}{
		{`"event":"push","status":"completed","conclusion":"success"`, "success"},
		{`"event":"push","status":"completed","conclusion":"failure"`, "failure"},
		{`"event":"push","status":"completed","conclusion":"skipped"`, ""},
		{`"event":"push","status":"completed"`, ""},
		{`"event":"push","status":"in_progress","conclusion":"success"`, "running"},
		{`"event":"workflow_dispatch","status":"completed","conclusion":"success"`, ""},
	} {
		var run workflowRun
		if err := json.Unmarshal([]byte("{"+identity+","+tc.fields+"}"), &run); err != nil {
			t.Fatal(err)
		}
		if err := run.normalize(); err != nil {
			t.Fatal(err)
		}
		if got := aggregateMatchingRuns([]workflowRun{run}, "tip", "stage"); got != tc.want || run.WorkflowID != "check.yml" {
			t.Errorf("%s: got %q for %q, want %q", tc.fields, got, run.WorkflowID, tc.want)
		}
	}
	for _, extra := range []string{"", `,"event":"push","commit_sha":"other"`} {
		var run workflowRun
		if json.Unmarshal([]byte("{"+identity+extra+"}"), &run) == nil && run.normalize() == nil {
			t.Errorf("accepted ambiguous run: %s", extra)
		}
	}
}

func TestGateUsesLatestPush(t *testing.T) {
	const run = `"path":".gitea/workflows/check.yml","head_branch":"stage","head_sha":"tip","status":"completed"`
	var runs []workflowRun
	if err := json.Unmarshal([]byte(`[
		{`+run+`,"id":1,"event":"push","run_number":1,"conclusion":"success"},
		{`+run+`,"id":2,"event":"push","run_number":2,"run_attempt":2,"conclusion":"failure"},
		{`+run+`,"id":2,"event":"push","run_number":2,"run_attempt":1,"conclusion":"success"},
		{`+run+`,"id":3,"event":"schedule","run_number":3,"conclusion":"success"}
	]`), &runs); err != nil {
		t.Fatal(err)
	}
	for i := range runs {
		if err := runs[i].normalize(); err != nil {
			t.Fatal(err)
		}
	}
	const want = "failure"
	for range 2 {
		if got := aggregateMatchingRuns(runs, "tip", "stage"); got != want {
			t.Errorf("gate = %q, want %q", got, want)
		}
		runs[1], runs[2] = runs[2], runs[1]
	}
	if aggregateMatchingRuns(runs, "old", "stage") != "" || aggregateMatchingRuns(runs, "tip", "other") != "" {
		t.Error("unrelated run matched")
	}
}

func TestSkippedGateDoesNotPass(t *testing.T) {
	run := workflowRun{CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci.yml", IndexInRepo: 1, Status: "skipped"}
	if got := aggregateMatchingRuns([]workflowRun{run}, "tip", "stage"); got != "" {
		t.Errorf("skipped workflow = %q, want no verdict", got)
	}
	task := workflowTask{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci.yml", RunNumber: 1, Status: "skipped"}
	c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{task}})
	if got, err := c.RunStatus(context.Background(), "o", "r", "tip", "stage"); err != nil || got != "" {
		t.Errorf("skipped tasks = %q, %v, want no verdict", got, err)
	}
}

func TestGateRejectsAmbiguousEvidence(t *testing.T) {
	for _, rows := range []string{
		`{"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"status":"success"},
		 {"commit_sha":"tip","prettyref":"stage","index_in_repo":2,"status":"skipped"}`,
		`{"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"workflow_id":"ci","status":"success","event":"push"},
		 {"commit_sha":"tip","prettyref":"stage","index_in_repo":2,"workflow_id":"ci","status":"success"}`,
	} {
		var runs []workflowRun
		if err := json.Unmarshal([]byte("["+rows+"]"), &runs); err != nil {
			t.Fatal(err)
		}
		if aggregateMatchingRuns(runs, "tip", "stage") != "" {
			t.Errorf("accepted ambiguous runs %s", rows)
		}
	}
}

func TestGateReadsAdvertisedPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, `{"total_count":2,"workflow_runs":[{"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"workflow_id":"ci","status":"success"}]}`)
		case "2":
			fmt.Fprint(w, `{"total_count":2,"workflow_runs":[{"commit_sha":"tip","prettyref":"stage","index_in_repo":2,"workflow_id":"ci","status":"failure"}]}`)
		default:
			http.Error(w, "unexpected page", http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	if got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "failure" {
		t.Fatalf("gate = %q, %v, want failure", got, err)
	}
}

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
				fmt.Fprint(w, `{"total_count":2,"workflow_runs":[]}`)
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

func TestLegacyTaskPageSize(t *testing.T) {
	for _, code := range []int{400, 422} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/repos/o/r/actions/tasks" {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("limit") != "50" {
				w.WriteHeader(code)
				return
			}
			var tasks []workflowTask
			if r.URL.Query().Get("page") == "1" {
				tasks = append(tasks, workflowTask{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 1, Status: "success", ID: 1})
			} else {
				tasks = []workflowTask{}
			}
			json.NewEncoder(w).Encode(tasksResponse{WorkflowRuns: tasks})
		}))
		got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage")
		srv.Close()
		if err != nil || got != "success" {
			t.Errorf("HTTP %d: got %q, %v", code, got, err)
		}
	}
}

func TestRejectMixedRunFormats(t *testing.T) {
	runs := runsResponse{WorkflowRuns: []workflowRun{
		{ID: 1, Event: "push", CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci.yml", IndexInRepo: 1, Status: "failure"},
		{ID: 2, Event: "push", HeadSHA: "tip", HeadBranch: "stage", Path: ".gitea/workflows/ci.yml", RunNumber: 2, Status: "completed", Conclusion: "success"},
	}}
	c := newRunStatusDualEndpointClient(t, runs, tasksResponse{})
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || got != "" {
		t.Fatalf("compared run numbers from different formats: %q, %v", got, err)
	}
}

func TestRejectPartialActionsPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "1" {
			json.NewEncoder(w).Encode(runsResponse{WorkflowRuns: []workflowRun{
				{ID: 1, CommitSHA: "tip", PrettyRef: "stage", IndexInRepo: 1, Status: "success"},
			}})
			return
		}
		w.WriteHeader(http.StatusPartialContent)
		fmt.Fprint(w, `{"workflow_runs":[]}`)
	}))
	defer srv.Close()
	if got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || got != "" {
		t.Fatalf("partial listing: %q, %v", got, err)
	}
}
