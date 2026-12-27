package forge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func TestTraceRunEvidence(t *testing.T) {
	gate, err := ParseRequiredChecks("build", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range []*RequiredChecks{nil, gate} {
		c := newRunStatusDualEndpointClient(t, runsResponse{TotalCount: 4, WorkflowRuns: []workflowRun{
			{ID: 5, Attempt: 2, HTMLURL: "https://forge.example.org/o/r/actions/runs/9", IndexInRepo: 9, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "success"},
			{ID: 4, IndexInRepo: 4, Event: "push", CommitSHA: "sha", PrettyRef: "other", WorkflowID: "build", Status: "failure"},
			{ID: 3, IndexInRepo: 3, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "failure"},
			{ID: 2, IndexInRepo: 2, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "docs", Status: "skipped"},
		}}, tasksResponse{})
		c.cfg.Required = g
		var got []RunEvidence
		ctx := WithRunEvidence(t.Context(), &got, "https://forge.example.org/o/r")
		status, err := c.RunStatus(ctx, "o", "r", "sha", "stage")
		want := []RunEvidence{{ID: 2, Workflow: "docs", Status: "skipped"}, {ID: 5, Workflow: "build", Attempt: 2, Index: 9, Status: "success"}}
		if err != nil || status != "success" || !reflect.DeepEqual(got, want) {
			t.Fatalf("status %q, evidence %v, error %v", status, got, err)
		}
	}
}

func TestTraceEvidenceLimits(t *testing.T) {
	var got []RunEvidence
	measureRuns(WithRunEvidence(t.Context(), &got, "https://forge.example.org/o/r"), map[string]workflowRun{
		"a": {ID: 7, IndexInRepo: 9, HTMLURL: "https://other.example.org/o/r/actions/runs/9", Status: "@someone"},
		"b": {Status: "success"},
	})
	if !reflect.DeepEqual(got, []RunEvidence{{ID: 7, Status: "unknown"}}) {
		t.Fatalf("unexpected evidence %v", got)
	}
	var pr PullRequest
	if err := json.Unmarshal([]byte(`{"merge_commit_sha":"merged"}`), &pr); err != nil || pr.MergeCommitSHA != "merged" {
		t.Fatalf("missing merge revision %q, %v", pr.MergeCommitSHA, err)
	}
}

func TestTraceRequiredJobs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			if emptyActionPage(w, r) {
				return
			}
			_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 1, WorkflowRuns: []workflowRun{
				{ID: 5, IndexInRepo: 9, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "success"},
			}})
		case "/api/v1/repos/o/r/actions/runs/5/jobs":
			_ = json.NewEncoder(w).Encode([]gateJob{
				{5, 1, "old", "success"}, {5, 2, "unit", "success"}, {5, 2, "unused", "skipped"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "test")
	c.cfg.Required, _ = ParseRequiredChecks("", "build:unit")
	var got []RunEvidence
	status, err := c.RunStatus(WithRunEvidence(t.Context(), &got, ""), "o", "r", "sha", "stage")
	raw, _ := json.Marshal(got)
	if err != nil || status != "success" || !strings.Contains(string(raw), `"workflow":"build"`) ||
		len(got) != 1 || got[0].Attempt != 2 || !strings.Contains(string(raw), `"unit":"success"`) || strings.Contains(string(raw), "old") {
		t.Fatalf("wrong attempt evidence: %s, %s, %v", status, raw, err)
	}
}

func TestTraceInvalidJobAttempt(t *testing.T) {
	run := workflowRun{ID: 5, Attempt: 1}
	got := []RunEvidence{{ID: 5, Attempt: 1}}
	ctx := WithRunEvidence(t.Context(), &got, "")
	jobs := currentJobs(ctx, run, []gateJob{{5, 2, "unit", "success"}})
	if jobs != nil || !got[0].Incomplete || got[0].Jobs != nil {
		t.Fatal("invalid jobs indistinguishable from an omitted lookup", got)
	}
}

func TestTraceStablePendingState(t *testing.T) {
	runs := map[string]workflowRun{"a": {Status: "queued"}, "b": {Status: "running"}}
	for range 100 {
		if got := aggregateStatus(runs); got != "running" {
			t.Fatalf("active run hidden by %q", got)
		}
	}
}

func TestRequiredJobOutcome(t *testing.T) {
	for _, tc := range []struct{ job, want string }{
		{"failure", "failure"}, {"cancelled", "cancelled"}, {"error", "error"},
		{"skipped", ""}, {"success", "success"}, {"duplicate", ""}, {"partial", ""},
	} {
		t.Run(tc.job, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/jobs") {
					jobs := []gateJob{{5, 1, "unit", tc.job}}
					if tc.job == "partial" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
						w.Header().Set("X-Total-Count", "2")
						jobs[0].Status = "success"
					}
					if tc.job == "duplicate" {
						jobs = []gateJob{{5, 1, "unit", "success"}, {5, 1, "unit", "success"}}
					}
					_ = json.NewEncoder(w).Encode(jobs)
					return
				}
				if emptyActionPage(w, r) {
					return
				}
				_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 1, WorkflowRuns: []workflowRun{
					{ID: 5, IndexInRepo: 9, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "success"},
				}})
			}))
			defer srv.Close()
			c := New(srv.URL, "test")
			c.limiter = newTokenBucket(1000, 1000)
			c.cfg.Required, _ = ParseRequiredChecks("", "build:unit")
			if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil && tc.job != "partial" || got != tc.want {
				t.Fatalf("status %q, want %q, err %v", got, tc.want, err)
			}
		})
	}
}

func TestConflictingWorkflowAttempts(t *testing.T) {
	a := workflowRun{ID: 1, WorkflowID: "build", CommitSHA: "tip", PrettyRef: "stage", Event: "push", Status: "success", IndexInRepo: 1, Attempt: 1}
	b := a
	b.Attempt, b.Status = 2, "failure"
	for _, runs := range [][]workflowRun{{a, b}, {b, a}} {
		if aggregateMatchingRuns(runs, "tip", "stage") == "success" {
			t.Error("accepted a failed retry")
		}
	}
	b.Status = "success"
	for _, runs := range [][]workflowRun{{a, a, b}, {b, a, a}} {
		if aggregateMatchingRuns(runs, "tip", "stage") != "success" {
			t.Error("older duplicate masked the latest attempt")
		}
	}
}

func TestIncompleteWorkflowRuns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") != "1" {
			http.Error(w, "inconsistent count", http.StatusBadRequest)
			return
		}
		w.Header().Set("Link", `<?page=2>; rel="next"`)
		_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 1, WorkflowRuns: []workflowRun{
			{ID: 5, IndexInRepo: 9, Event: "push", CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "build", Status: "success"},
		}})
	}))
	defer srv.Close()
	c := New(srv.URL, "test")
	for _, required := range []bool{false, true} {
		if required {
			var err error
			c.cfg.Required, err = ParseRequiredChecks("build", "")
			if err != nil {
				t.Fatal(err)
			}
		}
		if got, _ := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); got == "success" {
			t.Errorf("accepted incomplete run listing, required=%v", required)
		}
	}
}

func TestIncompleteActionEvidence(t *testing.T) {
	for _, tasks := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tasks {
				if !strings.HasSuffix(r.URL.Path, "/tasks") {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Link", `<?page=2>; rel="next"`)
				_ = json.NewEncoder(w).Encode(tasksResponse{TotalCount: 1, WorkflowRuns: []workflowTask{
					{RunNumber: 1, HeadSHA: "sha", HeadBranch: "stage", Status: "success"},
				}})
				return
			}
			w.Header().Set("X-Total-Count", "2")
			_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 1, WorkflowRuns: []workflowRun{
				{IndexInRepo: 1, CommitSHA: "sha", PrettyRef: "stage", Status: "success"},
			}})
		}))
		c := New(srv.URL, "test")
		got, _ := c.RunStatus(t.Context(), "o", "r", "sha", "stage")
		srv.Close()
		if got == "success" {
			t.Errorf("accepted inconsistent action evidence, tasks=%v", tasks)
		}
	}
}
