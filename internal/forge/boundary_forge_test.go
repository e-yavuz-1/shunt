package forge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRejectPartialForgeReads(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"comments", `[{"id":1,"body":"first"}]`},
		{"pull", `{"number":1,"head":{"sha":"tip"}}`},
		{"pulls", `[{"number":1,"head":{"sha":"tip"}}]`},
		{"statuses", `[{"id":1,"context":"gate","status":"success"}]`},
		{"timeline", `[{"id":1,"type":"pull_scheduled_merge"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("page") == "2" {
					fmt.Fprint(w, "[]")
					return
				}
				w.Header().Set("X-Total-Count", "1")
				w.WriteHeader(http.StatusPartialContent)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			c := New(server.URL, "test")
			var err error
			switch tc.name {
			case "comments":
				_, err = c.listIssueComments(t.Context(), "o", "r", 1)
			case "pull":
				_, err = c.GetPRState(t.Context(), "o", "r", 1)
			case "pulls":
				_, err = c.ListOpenPRs(WithHeadCheck(t.Context(), 1, "tip"), "o", "r", "")
			case "statuses":
				_, err = c.CommitStatuses(t.Context(), "o", "r", "tip")
			case "timeline":
				_, err = c.AutomergeState(t.Context(), "o", "r", 1)
			}
			if err == nil {
				t.Error("accepted partial HTTP response as complete evidence")
			}
		})
	}
}

func TestContradictoryTaskConclusion(t *testing.T) {
	c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", Event: "push", RunNumber: 1, Status: "success", Conclusion: "failure"},
	}})
	if status, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil && status == "success" {
		t.Error("task success overrode its failure conclusion")
	}
}

func TestEnsureBranchProtectionRejectsShadowedExactRule(t *testing.T) {
	const exact = `{"rule_name":"main","enable_push":true,"enable_push_whitelist":true,"enable_status_check":true,"status_check_contexts":["merge-queue"]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected protection write: %s", r.Method)
		}
		switch r.URL.Path {
		case "/api/v1/repos/o/r/branch_protections/main":
			fmt.Fprint(w, exact)
		case "/api/v1/repos/o/r/branch_protections":
			fmt.Fprintf(w, `[{"rule_name":"*"},%s]`, exact)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	defer server.Close()
	changed, err := New(server.URL, "test").EnsureBranchProtection(t.Context(), "o", "r", "main", "merge-queue", "bot")
	if changed || err == nil {
		t.Errorf("accepted shadowed protection: changed=%t, err=%v", changed, err)
	}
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
		if got := aggregateMatchingRuns([]workflowRun{run}, "tip", "stage"); got != tc.want || run.WorkflowID != "check.yml" {
			t.Fatalf("%s: got %q for %q, want %q", tc.fields, got, run.WorkflowID, tc.want)
		}
	}
	for _, extra := range []string{"", `,"event":"push","commit_sha":"other"`} {
		var run workflowRun
		if json.Unmarshal([]byte("{"+identity+extra+"}"), &run) == nil {
			t.Fatalf("accepted ambiguous run: %s", extra)
		}
	}
}

func TestBoundaryPages(t *testing.T) {
	for _, mode := range []string{"timeline", "reviews", "review-count", "review-short", "legacy", "links"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				page := r.URL.Query().Get("page")
				switch mode {
				case "timeline":
					w.Header().Set("X-Total-Count", "1")
					switch page {
					case "1":
						fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
					case "2":
						fmt.Fprint(w, `[{"id":2,"type":"pull_cancel_scheduled_merge"}]`)
					default:
						fmt.Fprint(w, "[]")
					}
				case "reviews", "review-count", "review-short":
					if mode == "review-count" {
						w.Header().Set("X-Total-Count", "2")
					} else if mode == "reviews" && page == "1" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
					}
					switch page {
					case "1":
						fmt.Fprint(w, `[{"id":1,"official":true,"state":"APPROVED"}]`)
					case "2":
						fmt.Fprint(w, `[{"id":2,"official":true,"state":"REQUEST_CHANGES"}]`)
					default:
						fmt.Fprint(w, "[]")
					}
				case "legacy", "links":
					if mode == "legacy" {
						w.Header().Set("X-Total-Count", "1")
					} else if page == "1" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
					}
					switch {
					case page == "1":
						fmt.Fprint(w, `{"workflow_runs":[{"id":1,"workflow_id":"unit","commit_sha":"tip","prettyref":"stage","event":"push","index_in_repo":1,"status":"success"}]}`)
					case mode == "links" && page == "2":
						fmt.Fprint(w, `{"workflow_runs":[{"id":2,"workflow_id":"unit","commit_sha":"tip","prettyref":"stage","event":"push","index_in_repo":2,"status":"failure"}]}`)
					default:
						fmt.Fprint(w, `{"workflow_runs":[]}`)
					}
				}
			}))
			defer server.Close()
			c := New(server.URL, "test")
			c.cfg.StrictPagination = mode == "timeline" || mode == "legacy"
			switch mode {
			case "timeline":
				state, err := c.AutomergeState(t.Context(), "o", "r", 1)
				if err == nil && state.Scheduled {
					t.Error("missed withdrawal under strict pagination")
				}
			case "reviews", "review-count", "review-short":
				rows, err := c.ListReviews(t.Context(), "o", "r", 1)
				if err != nil || len(rows) != 2 || rows[1].State != "REQUEST_CHANGES" {
					t.Errorf("missed rejection: %v, %v", rows, err)
				}
			case "legacy", "links":
				want := "success"
				if mode == "links" {
					want = "failure"
				}
				status, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage")
				if err != nil || status != want {
					t.Errorf("header-only pagination: got %q, %v, want %q", status, err, want)
				}
			}
		})
	}
}

func TestRejectIncompletePagination(t *testing.T) {
	for _, mode := range []string{"timeline", "runs", "zero-count", "shared-head"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				first := r.URL.Query().Get("page") == "1"
				if first && mode != "zero-count" {
					w.Header().Set("Link", `<?page=2>; rel="next"`)
				}
				switch {
				case mode == "timeline" && first:
					fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
				case mode == "shared-head" && first:
					fmt.Fprint(w, `[{"number":1,"head":{"sha":"tip"}}]`)
				case mode == "timeline" || mode == "shared-head":
					fmt.Fprint(w, "[]")
				case !first:
					fmt.Fprint(w, `{"workflow_runs":[]}`)
				case mode == "zero-count":
					fmt.Fprint(w, `{"total_count":0,"workflow_runs":[{"id":1,"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"status":"success"}]}`)
				default:
					fmt.Fprint(w, `{"workflow_runs":[{"id":1,"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"status":"success"}]}`)
				}
			}))
			defer server.Close()
			c := New(server.URL, "test")
			if mode == "timeline" {
				if state, err := c.AutomergeState(t.Context(), "o", "r", 1); err == nil || state.Scheduled {
					t.Errorf("accepted incomplete timeline: %v, %v", state, err)
				}
			} else if mode == "shared-head" {
				ctx := WithHeadCheck(t.Context(), 1, "tip")
				if rows, err := c.ListOpenPRs(ctx, "o", "r", ""); err == nil || len(rows) != 0 {
					t.Errorf("accepted incomplete head listing: %v, %v", rows, err)
				}
			} else if status, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || status != "" {
				t.Errorf("accepted incomplete action listing: %q, %v", status, err)
			}
		})
	}
}

func TestOpenListingReusesSupportedPageSize(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("X-Total-Count", "51")
		first, last := 1, 51
		if r.URL.Query().Get("limit") == "50" {
			if r.URL.Query().Get("page") == "1" {
				last = 50
			} else {
				first = 51
			}
		}
		fmt.Fprint(w, "[")
		for n := first; n <= last; n++ {
			if n > first {
				fmt.Fprint(w, ",")
			}
			fmt.Fprintf(w, `{"number":%d,"head":{"sha":"head-%d"}}`, n, n)
		}
		fmt.Fprint(w, "]")
	}))
	defer server.Close()
	c := New(server.URL, "test")
	for _, ctx := range []context.Context{WithHeadCheck(t.Context(), 0, ""), t.Context()} {
		if rows, err := c.ListOpenPRs(ctx, "o", "r", ""); err != nil || len(rows) != 51 {
			t.Fatalf("listing: %d, %v", len(rows), err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("two fresh lists took %d requests", calls.Load())
	}
}

func TestStatusWithoutIDIsNotAbsent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "1")
		fmt.Fprint(w, `[{"context":"gate","status":"pending"}]`)
	}))
	defer server.Close()
	status, found, err := New(server.URL, "test").LatestCommitStatus(t.Context(), "o", "r", "tip", "gate")
	if err != nil || !found || status.Status != "pending" {
		t.Fatalf("lost existing decision: %+v, %v, %v", status, found, err)
	}
}

func TestCommitStatusShortPages(t *testing.T) {
	for _, mode := range []string{"next", "total", "short"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				page := r.URL.Query().Get("page")
				if mode == "total" {
					w.Header().Set("X-Total-Count", "2")
				} else if mode == "next" && page == "1" {
					w.Header().Set("Link", `<?page=2>; rel="next"`)
				}
				switch page {
				case "1":
					fmt.Fprint(w, `[{"id":1,"context":"gate","status":"success"}]`)
				case "2":
					fmt.Fprint(w, `[{"id":2,"context":"gate","status":"failure"}]`)
				default:
					fmt.Fprint(w, "[]")
				}
			}))
			defer server.Close()
			c := New(server.URL, "test")
			rows, err := c.CommitStatuses(t.Context(), "o", "r", "tip")
			if err != nil || len(rows) != 1 || rows[0].Status != "failure" {
				t.Errorf("missed newer failure: %v, %v", rows, err)
			}
			row, ok, err := c.LatestCommitStatus(t.Context(), "o", "r", "tip", "gate")
			if err != nil || !ok || row.Status != "failure" {
				t.Errorf("wrong latest status: %v, %v, %v", row, ok, err)
			}
		})
	}
}

func TestGateMissingOrder(t *testing.T) {
	runs := runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
		{CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci", IndexInRepo: 8, Status: "success"},
		{CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci", Status: "failure"},
	}}
	tasks := tasksResponse{TotalCount: 2, WorkflowRuns: []workflowTask{
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 8, Status: "success"},
		{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", Status: "failure"},
	}}
	for name, c := range map[string]*Client{
		"runs":  newRunStatusDualEndpointClient(t, runs, tasksResponse{}),
		"tasks": newRunStatusTestClient(t, tasks),
	} {
		if got, _ := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); got == "success" {
			t.Errorf("%s ignored an unordered failure", name)
		}
	}
}

func TestStrictRunCount(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		status := "success"
		if page != "1" {
			status = "running"
		}
		fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":%s,"index_in_repo":%s,"workflow_id":"ci","event":"push","commit_sha":"tip","prettyref":"stage","status":"%s"}]}`, page, page, status)
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	c.cfg.StrictPagination = true
	c.cfg.Required, _ = ParseRequiredChecks("ci", "")
	if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || got != "" {
		t.Errorf("trusted incomplete gate: %q, %v", got, err)
	}
	if busy, err := c.StageBusy(t.Context(), "o", "r", "stage", "tip"); err == nil && !busy {
		t.Error("missed running sibling")
	}
}

func TestStageBusyWithoutCount(t *testing.T) {
	for _, tasks := range []bool{false, true} {
		for _, active := range []bool{false, true} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tasks && r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
					http.NotFound(w, r)
					return
				}
				page := r.URL.Query().Get("page")
				status := "cancelled"
				switch page {
				case "1":
				case "2":
					if active {
						status = "running"
					}
				default:
					fmt.Fprint(w, `{"workflow_runs":[]}`)
					return
				}
				if tasks {
					fmt.Fprintf(w, `{"workflow_runs":[{"head_sha":"tip","head_branch":"stage","run_number":%s,"status":"%s"}]}`, page, status)
				} else {
					fmt.Fprintf(w, `{"workflow_runs":[{"id":%s,"commit_sha":"tip","prettyref":"stage","status":"%s"}]}`, page, status)
				}
			}))
			c := New(srv.URL, "")
			c.cfg.StrictPagination = true
			busy, err := c.StageBusy(t.Context(), "o", "r", "stage", "tip")
			srv.Close()
			if err != nil || busy != active {
				t.Errorf("tasks=%t active=%t: busy=%t, %v", tasks, active, busy, err)
			}
		}
	}
}

func TestLegacyTaskPageSize(t *testing.T) {
	for _, code := range []int{400, 422} {
		var rejected atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v1/repos/o/r/actions/tasks" {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("limit") != "50" {
				rejected.Store(true)
				w.WriteHeader(code)
				return
			}
			tasks := []workflowTask{}
			task := workflowTask{HeadSHA: "tip", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 1, Status: "success", ID: 1}
			switch r.URL.Query().Get("page") {
			case "1":
				tasks = append(tasks, task)
			case "2":
				if code == 422 {
					task.RunNumber, task.ID, task.Status = 2, 2, "failure"
					tasks = append(tasks, task)
				}
			}
			json.NewEncoder(w).Encode(tasksResponse{WorkflowRuns: tasks})
		}))
		got, err := New(srv.URL, "token").RunStatus(t.Context(), "o", "r", "tip", "stage")
		srv.Close()
		want := "success"
		if code == 422 {
			want = "failure"
		}
		if !rejected.Load() || err != nil || got != want {
			t.Errorf("HTTP %d: got %q, %v", code, got, err)
		}
	}
}

func TestRejectMixedRunFormats(t *testing.T) {
	runs := runsResponse{WorkflowRuns: []workflowRun{
		{ID: 1, Event: "push", CommitSHA: "tip", PrettyRef: "stage", WorkflowID: "ci.yml", IndexInRepo: 1, Status: "failure"},
		{ID: 2, Event: "push", HeadSHA: "tip", HeadBranch: "stage", Path: ".gitea/workflows/ci.yml", RunNumber: 2, Status: "completed", Conclusion: "success"},
	}}
	required, err := ParseRequiredChecks("ci.yml", "")
	if err != nil {
		t.Fatal(err)
	}
	for name, checks := range map[string]*RequiredChecks{"default": nil, "required": required} {
		t.Run(name, func(t *testing.T) {
			c := newRunStatusDualEndpointClient(t, runs, tasksResponse{})
			c.cfg.Required = checks
			if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || got != "" {
				t.Fatalf("compared run numbers from different formats: %q, %v", got, err)
			}
		})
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

func TestRejectRedirectedWrite(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			t.Error("followed redirect from status endpoint")
			return
		}
		http.Redirect(w, r, "/login", http.StatusFound)
	}))
	defer srv.Close()
	if err := New(srv.URL, "token").SetCommitStatus(t.Context(), "o", "r", "tip", "queue", "success", "", ""); err == nil {
		t.Fatal("accepted login page as a successful status write")
	}
}

func TestStagingProtectionPriority(t *testing.T) {
	own := BranchProtection{RuleName: "mq/main/staging*", EnablePush: true, EnablePushWhitelist: true, PushWhitelistUsernames: []string{"bot"}}
	shared := BranchProtection{RuleName: "mq/*/staging*", EnablePush: true}
	for _, tc := range []struct {
		name  string
		rules []BranchProtection
		ok    bool
	}{
		{"shadowed", []BranchProtection{shared, own}, false},
		{"missing", []BranchProtection{shared}, false},
		{"incomplete list", []BranchProtection{}, false},
		{"literal", []BranchProtection{{RuleName: "mq/main/staging-1-2"}, own}, false},
		{"question mark", []BranchProtection{{RuleName: "mq/m?in/staging-?"}, own}, false},
		{"nested literal", []BranchProtection{{RuleName: "mq/main/staging-1/other"}, own}, true},
		{"different depth", []BranchProtection{{RuleName: "mq/main/staging*/other"}, own}, true},
		{"partial overlap", []BranchProtection{{RuleName: "mq/main/staging-1*"}, own}, false},
		{"unsupported", []BranchProtection{{RuleName: "mq/**"}, own}, false},
		{"first", []BranchProtection{own, shared}, true},
		{"unrelated", []BranchProtection{{RuleName: "mq/*/other*"}, own}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method != http.MethodGet:
					t.Errorf("unexpected staging protection write: %s", r.Method)
				case r.URL.Path == "/api/v1/repos/o/r/branch_protections":
					_ = json.NewEncoder(w).Encode(tc.rules)
				case tc.name == "missing":
					http.NotFound(w, r)
				default:
					_ = json.NewEncoder(w).Encode(own)
				}
			}))
			defer srv.Close()
			changed, err := New(srv.URL, "token").EnsureStagingBranchProtection(t.Context(), "o", "r", "main", "bot")
			if changed || (err == nil) != tc.ok {
				t.Fatalf("changed=%t err=%v", changed, err)
			}
		})
	}
}
