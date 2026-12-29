package forge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestReviewAndHookPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected write: %s", r.Method)
			http.Error(w, "unexpected", 400)
			return
		}
		w.Header().Set("X-Total-Count", "51")
		if r.URL.Query().Get("page") == "1" {
			_ = json.NewEncoder(w).Encode(make([]struct{}, issuePageLimit))
		} else if strings.HasSuffix(r.URL.Path, "/reviews") {
			_ = json.NewEncoder(w).Encode([]Review{{State: "REQUEST_CHANGES"}})
		} else {
			_ = json.NewEncoder(w).Encode([]Hook{{
				Type: "gitea", Active: true, Events: shuntWebhookEvents,
				Config: map[string]string{"url": "target", "content_type": "json"},
			}})
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "token")
	reviews, err := c.ListReviews(t.Context(), "o", "r", 1)
	if err != nil || len(reviews) != issuePageLimit+1 || reviews[issuePageLimit].State != "REQUEST_CHANGES" {
		t.Errorf("reviews %v, error %v", reviews, err)
	}
	if changed, err := c.EnsureWebhook(t.Context(), "o", "r", "target", ""); err != nil || changed {
		t.Fatalf("missed existing hook: %v, %v", changed, err)
	}
}

func TestTopicDiscoveryPagesPastArchivedRepos(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := r.URL.Query().Get("page")
		var resp repoSearchResp
		switch page {
		case "", "1":
			resp.Data = make([]repoSearchItem, 50)
			for i := range resp.Data {
				resp.Data[i].Archived = true
			}
		case "2":
			resp.Data = []repoSearchItem{{Name: "last"}}
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()
	repos, err := New(srv.URL, "token").SearchReposByTopic(t.Context(), "queue")
	if err != nil || len(repos) != 1 || repos[0].Name != "last" {
		t.Fatalf("repos %v, error %v", repos, err)
	}
}

func TestScheduleAutomergeSendsQueuedMergeRequest(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/repos/o/r/pulls/7/merge" {
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	result, err := c.ScheduleAutomerge(context.Background(), "o", "r", 7, "rebase", "abc123")
	if err != nil {
		t.Fatalf("ScheduleAutomerge: %v", err)
	}
	if !result.Eligible {
		t.Fatalf("expected eligible result")
	}
	if got["Do"] != "rebase" || got["head_commit_id"] != "abc123" || got["merge_when_checks_succeed"] != true {
		t.Fatalf("request body = %#v", got)
	}
}

func TestScheduleAutomergeTreatsAlreadyScheduledAsSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "pull request is already scheduled to auto merge when checks succeed", http.StatusConflict)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	result, err := c.ScheduleAutomerge(context.Background(), "o", "r", 7, "rebase", "abc123")
	if err != nil {
		t.Fatalf("ScheduleAutomerge: %v", err)
	}
	if !result.Eligible {
		t.Fatalf("expected eligible result for already-scheduled PR")
	}
}

func TestCancelAutomergeReportsWhetherScheduleExisted(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		cancelled bool
	}{
		{name: "cancelled", status: http.StatusNoContent, cancelled: true},
		{name: "missing", status: http.StatusNotFound, cancelled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodDelete || r.URL.Path != "/api/v1/repos/o/r/pulls/7/merge" {
					t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()

			c := New(srv.URL, "token")
			cancelled, err := c.CancelAutomerge(context.Background(), "o", "r", 7)
			if err != nil {
				t.Fatalf("CancelAutomerge: %v", err)
			}
			if cancelled != tc.cancelled {
				t.Fatalf("cancelled = %v, want %v", cancelled, tc.cancelled)
			}
		})
	}
}

func TestListReviewsParsesReviewFlags(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/pulls/7/reviews" {
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Total-Count", "3")
		fmt.Fprint(w, `[{"state":"APPROVED","official":true,"dismissed":false,"stale":true},{"state":"REQUEST_CHANGES","official":true},{"state":"COMMENT","official":false}]`)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	reviews, err := c.ListReviews(context.Background(), "o", "r", 7)
	if err != nil {
		t.Fatalf("ListReviews: %v", err)
	}
	if len(reviews) != 3 {
		t.Fatalf("reviews = %d, want 3", len(reviews))
	}
	if reviews[0] != (Review{State: "APPROVED", Official: true, Stale: true}) {
		t.Fatalf("review[0] = %+v", reviews[0])
	}
	if reviews[1] != (Review{State: "REQUEST_CHANGES", Official: true}) {
		t.Fatalf("review[1] = %+v", reviews[1])
	}
}

func TestGetPRNotFound(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/pulls/2" {
			fmt.Fprint(w, `{"number":2,"merged":true,"merge_commit_sha":"tip"}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	c := New(srv.URL, "token")
	for _, n := range []int{1, 2} {
		if _, err := c.GetPR(t.Context(), "o", "r", n); err == nil || errors.Is(err, ErrNotFound) != (n == 1) {
			t.Errorf("PR %d: expected only a missing PR to return ErrNotFound, got %v", n, err)
		}
	}
}

func TestGetPRReportsMergeParent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls/7":
			fmt.Fprint(w, `{"merged":true,"merge_commit_sha":"abc"}`)
		case "/api/v1/repos/o/r/git/commits/abc":
			fmt.Fprint(w, `{"parents":[{"sha":"base"},{"sha":"topic"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	pr, err := New(srv.URL, "token").GetPR(t.Context(), "o", "r", 7)
	if err != nil {
		t.Fatal(err)
	}
	if pr.MergeCommitSHA != "abc" || pr.MergeParentSHA != "base" {
		t.Fatalf("merge = %q, first parent = %q", pr.MergeCommitSHA, pr.MergeParentSHA)
	}
}

func TestCancellationDoesNotMaskFailure(t *testing.T) {
	if status := gateStatus([]string{"cancelled", "failure"}); status != "failure" {
		t.Fatalf("lost failure: %s", status)
	}
}

func TestGetPRRejectsParentFromAnotherCommit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pulls/1") {
			fmt.Fprint(w, `{"merged":true,"merge_commit_sha":"tip"}`)
			return
		}
		fmt.Fprint(w, `{"sha":"other","parents":[{"sha":"base"}]}`)
	}))
	defer srv.Close()
	pr, err := New(srv.URL, "").GetPR(t.Context(), "o", "r", 1)
	if err == nil && pr.MergeParentSHA != "" {
		t.Fatalf("trusted another commit's parent %q", pr.MergeParentSHA)
	}
}

func TestCommitIDIsNotTreeEvidence(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/pulls/1") {
			fmt.Fprint(w, `{"merged":true,"merge_commit_sha":"tip"}`)
			return
		}
		fmt.Fprint(w, `{"sha":"tip","commit":{"tree":{"sha":"tip"}},"parents":[{"sha":"base"},{"sha":"head"}]}`)
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	c.limiter = newTokenBucket(100, 100)
	pr, err := c.GetPR(t.Context(), "o", "r", 1)
	if err != nil || pr.MergeParentSHA != "base" || pr.MergeTreeSHA != "" {
		t.Fatalf("merge parent=%q tree=%q err=%v", pr.MergeParentSHA, pr.MergeTreeSHA, err)
	}
	pr.Head.Sha = "head"
	if _, err := c.StagingTrees(t.Context(), "o", "r", "tip", []PullRequest{pr}); err == nil {
		t.Fatal("accepted commit ID as staging tree")
	}
}

func TestStagingTreesFollowFirstParents(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch strings.TrimPrefix(r.URL.Path, "/api/v1/repos/o/r/") {
		case "git/commits/tip":
			fmt.Fprint(w, `{"sha":"tip","commit":{"tree":{"sha":"t2"}},"parents":[{"sha":"first"},{"sha":"h2"}]}`)
		case "git/commits/first":
			fmt.Fprint(w, `{"sha":"first","commit":{"tree":{"sha":"t1"}},"parents":[{"sha":"base"},{"sha":"h1"}]}`)
		case "pulls/1":
			fmt.Fprint(w, `{"merged":true,"merge_commit_sha":"landed"}`)
		case "git/commits/landed":
			fmt.Fprint(w, `{"sha":"landed","commit":{"tree":{"sha":"t1"}},"parents":[{"sha":"base"}]}`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	c.limiter = newTokenBucket(100, 100)
	prs := []PullRequest{{Number: 1}, {Number: 2}}
	prs[0].Head.Sha, prs[1].Head.Sha = "h1", "h2"
	trees, err := c.StagingTrees(t.Context(), "o", "r", "tip", prs)
	if err != nil || trees[1] != "t1" || trees[2] != "t2" {
		t.Fatalf("trees %v, error %v", trees, err)
	}
	pr, err := c.GetPR(t.Context(), "o", "r", 1)
	if err != nil || pr.MergeTreeSHA != trees[1] {
		t.Fatalf("native tree %q, error %v", pr.MergeTreeSHA, err)
	}
	prs[0].Head.Sha = "other"
	if _, err := c.StagingTrees(t.Context(), "o", "r", "tip", prs); err == nil {
		t.Fatal("accepted a different staged head")
	}
}

func TestBranchHeadReturnsTipCommit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/branches/main" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"name":"main","commit":{"id":"abc123def456","message":"x"}}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	sha, err := c.BranchHead(context.Background(), "o", "r", "main")
	if err != nil {
		t.Fatalf("BranchHead: %v", err)
	}
	if sha != "abc123def456" {
		t.Fatalf("BranchHead = %q, want abc123def456", sha)
	}
	if _, err := c.BranchHead(context.Background(), "o", "r", "gone"); err == nil {
		t.Fatal("BranchHead on a missing branch returned no error")
	}
}

func TestProtectedBranchMatchesFirstRuleFromListAndFailsClosed(t *testing.T) {
	rules := `[
		{"rule_name":"Main","required_approvals":2,"block_on_rejected_reviews":true,"ignore_stale_approvals":true},
		{"rule_name":"release/*","required_approvals":0},
		{"rule_name":"release/team/*","required_approvals":3}
	]`
	mode := "ok"
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/api/v1/repos/o/r/branch_protections" {
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if r.URL.RawQuery != "" {
			t.Errorf("unexpected query %q: list endpoint is unpaginated", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		if mode == "error" {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"message":"forbidden"}`)
			return
		}
		fmt.Fprint(w, rules)
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	// Plain rule names match case-insensitively.
	p, err := c.ProtectedBranch(context.Background(), "o", "r", "main")
	if err != nil {
		t.Fatalf("ProtectedBranch: %v", err)
	}
	if p.RuleName != "Main" || p.RequiredApprovals != 2 || !p.IgnoreStaleApprovals {
		t.Fatalf("protection = %+v, want plain Main rule via EqualFold", p)
	}

	// 'release/*' does not cross '/': release/team/1.2 must match release/team/*,
	// not the earlier release/* rule.
	p, err = c.ProtectedBranch(context.Background(), "o", "r", "release/team/1.2")
	if err != nil {
		t.Fatalf("ProtectedBranch (nested glob): %v", err)
	}
	if p.RuleName != "release/team/*" || p.RequiredApprovals != 3 {
		t.Fatalf("nested protection = %+v, want release/team/* rule", p)
	}

	// A 403 listing error must fail closed, never read as an unprotected branch.
	mode = "error"
	if _, err := c.ProtectedBranch(context.Background(), "o", "r", "main"); err == nil {
		t.Fatalf("ProtectedBranch (403) returned nil error, want fail-closed error")
	}
}

func TestProtectedBranchNoMatchSingleRequestAndUnsupportedGlobFailsClosed(t *testing.T) {
	calls := 0
	body := "[]"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, body)
	}))
	defer srv.Close()

	var rows []string
	for i := 0; i < 60; i++ {
		rows = append(rows, fmt.Sprintf(`{"rule_name":"other-%d","required_approvals":1}`, i))
	}
	body = "[" + strings.Join(rows, ",") + "]"
	p, err := New(srv.URL, "token").ProtectedBranch(context.Background(), "o", "r", "main")
	if err != nil {
		t.Fatalf("ProtectedBranch (60 non-matching rules): %v", err)
	}
	if calls != 1 {
		t.Fatalf("requests = %d, want exactly 1 (list endpoint is unpaginated)", calls)
	}
	if p.RuleName != "" || p.RequiredApprovals != 0 {
		t.Fatalf("protection (no match) = %+v, want zero value", p)
	}

	body = `[{"rule_name":"main-[0-9]","required_approvals":1}]`
	if _, err := New(srv.URL, "token").ProtectedBranch(context.Background(), "o", "r", "main-1"); err == nil {
		t.Fatalf("character-class rule returned nil error, want fail-closed error")
	}

	body = `[{"rule_name":"release/**","required_approvals":1}]`
	if _, err := New(srv.URL, "token").ProtectedBranch(context.Background(), "o", "r", "release/team/1.2"); err == nil {
		t.Fatalf("'**' super-glob rule returned nil error, want fail-closed error")
	}
}

func TestCommitStatusesPaginatesAndPicksLatestPerContext(t *testing.T) {
	base := time.Date(2026, 7, 17, 10, 0, 0, 0, time.UTC)
	var pages []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/commits/abc123/statuses" {
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		pages = append(pages, r.URL.Query().Get("page"))
		w.Header().Set("X-Total-Count", "51")
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("page") == "1" {
			rows := make([]string, 0, 50)
			rows = append(rows, fmt.Sprintf(`{"id":11,"context":"ci / unit","status":"failure","created_at":%q}`, base.Add(time.Minute).Format(time.RFC3339)))
			for i := 0; i < 49; i++ {
				rows = append(rows, fmt.Sprintf(`{"id":%d,"context":"other-%d","status":"success","created_at":%q}`, 20+i, i, base.Format(time.RFC3339)))
			}
			fmt.Fprintf(w, `[%s]`, strings.Join(rows, ","))
			return
		}
		// Higher index wins even if its created_at timestamp is earlier.
		fmt.Fprintf(w, `[{"id":12,"context":"ci / unit","status":"success","created_at":%q}]`, base.Format(time.RFC3339))
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	statuses, err := c.CommitStatuses(context.Background(), "o", "r", "abc123")
	if err != nil {
		t.Fatalf("CommitStatuses: %v", err)
	}
	if strings.Join(pages, ",") != "1,2" {
		t.Fatalf("pages fetched = %v, want [1 2]", pages)
	}
	if len(statuses) != 50 {
		t.Fatalf("len(statuses) = %d, want 50 distinct contexts", len(statuses))
	}
	for _, s := range statuses {
		if s.Context == "ci / unit" && s.Status != "success" {
			t.Fatalf("ci / unit status = %+v, want highest-index success", s)
		}
	}
}

func TestMatchGlob(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"ci / unit", "ci / unit", true},
		{"ci / unit", "ci / unit extra", false},
		{"checks / pre-commit *", "checks / pre-commit (pull_request)", true},
		{"checks / pre-commit *", "checks / c4 (pull_request)", false},
		{"*", "checks / c4 (pull_request)", true},
		{"release/*", "release/1.2/notes", true},
		{"ci/*/unit*", "ci/amd64/unit/matrix", true},
		{"a?c", "abc", true},
		{"?", "é", true},
		{"??", "é", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "abcX", false},
	}
	for _, tc := range cases {
		if got := MatchGlob(tc.pattern, tc.s); got != tc.want {
			t.Errorf("MatchGlob(%q, %q) = %v, want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}

func TestAutomergeStatePaginatesTimeline(t *testing.T) {
	scheduledAt := time.Date(2026, 7, 17, 10, 0, 0, 0, time.UTC)
	cancelledAt := scheduledAt.Add(time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/issues/7/timeline" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if got := r.URL.Query().Get("limit"); got != "50" {
			t.Fatalf("limit = %q, want 50", got)
		}
		switch r.URL.Query().Get("page") {
		case "1":
			comments := make([]timelineComment, issuePageLimit)
			comments[0] = timelineComment{ID: 1, Type: "pull_scheduled_merge", CreatedAt: scheduledAt}
			if err := json.NewEncoder(w).Encode(comments); err != nil {
				t.Fatal(err)
			}
		case "2":
			if err := json.NewEncoder(w).Encode([]timelineComment{{
				ID:        51,
				Type:      "pull_cancel_scheduled_merge",
				CreatedAt: cancelledAt,
			}}); err != nil {
				t.Fatal(err)
			}
		case "3":
			if err := json.NewEncoder(w).Encode([]timelineComment{}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	state, err := c.AutomergeState(context.Background(), "o", "r", 7)
	if err != nil {
		t.Fatalf("AutomergeState: %v", err)
	}
	if state.Scheduled || state.EventID != 51 || !state.UpdatedAt.Equal(cancelledAt) {
		t.Fatalf("state = %#v, want latest cancellation", state)
	}
}

// Forgejo filters a timeline page after paging, so page 1 of a long timeline can hold
// fewer than limit entries while the schedule sits on page 2 (zeta-reticuli/platform#1195:
// 49 entries on page 1, its pull_scheduled_merge on page 2).
func TestStrictPagination(t *testing.T) {
	for _, size := range []int{0, 1, 49, 50, 51, 100, 101, 500, 1000, 10000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var page int
				fmt.Sscan(r.URL.Query().Get("page"), &page)
				var rows []string
				for i := (page - 1) * 25; i < min(page*25, size); i++ {
					rows = append(rows, fmt.Sprintf(`{"number":%d}`, i+1))
				}
				fmt.Fprint(w, "["+strings.Join(rows, ",")+"]")
			}))
			defer srv.Close()
			c := New(srv.URL, "")
			c.cfg.StrictPagination = true
			c.limiter = newTokenBucket(1000, 1000)
			prs, err := c.ListOpenPRs(t.Context(), "o", "r", "")
			if err != nil || len(prs) != size || size > 0 && prs[size-1].Number != size {
				t.Fatalf("listed %d of %d PRs, error %v", len(prs), size, err)
			}
		})
	}
}

func TestStrictReviewPages(t *testing.T) {
	for _, id := range []int{0, 1, 2} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("page") {
			case "1":
				fmt.Fprint(w, `[{"id":1,"state":"APPROVED","official":true}]`)
			case "2":
				fmt.Fprintf(w, `[{"id":%d,"state":"APPROVED","official":true},{"id":3,"state":"COMMENT"}]`, id)
			default:
				fmt.Fprint(w, "[]")
			}
		}))
		c := New(srv.URL, "")
		c.cfg.StrictPagination = true
		c.limiter = newTokenBucket(100, 100)
		reviews, err := c.ListReviews(t.Context(), "o", "r", 1)
		srv.Close()
		if id == 2 {
			if err != nil || len(reviews) != 3 {
				t.Fatalf("distinct reviews: %v, %v", reviews, err)
			}
		} else if err == nil || reviews != nil {
			t.Errorf("accepted ambiguous review ID %d: %v", id, reviews)
		}
	}
}

func TestStrictPaginationRejectsPartialLists(t *testing.T) {
	for _, last := range []string{`[{"number":2},{"number":3}]`, "null", "["} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("page") {
			case "1":
				fmt.Fprint(w, `[{"number":1},{"number":2}]`)
			case "2":
				fmt.Fprint(w, last)
			default:
				fmt.Fprint(w, "[]")
			}
		}))
		c := New(srv.URL, "")
		c.cfg.StrictPagination = true
		c.limiter = newTokenBucket(100, 100)
		prs, err := c.ListOpenPRs(t.Context(), "o", "r", "")
		srv.Close()
		if err == nil || prs != nil {
			t.Errorf("accepted incomplete list ending with %s", last)
		}
	}
}

func TestScheduleHead(t *testing.T) {
	const push = `{"id":1,"type":"pull_push","body":"{\"commit_ids\":[\"first\",\"head\"]}"}`
	const schedule = `{"id":2,"type":"pull_scheduled_merge"}`
	for _, tc := range []struct {
		name, events, head string
		want               bool
	}{
		{"latest", schedule + "," + push, "head", true},
		{"wrong head", push + "," + schedule, "first", false},
		{"no evidence", schedule, "head", false},
		{"later push", schedule + "," + strings.Replace(push, "1", "3", 1), "head", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("page") == "1" {
					fmt.Fprint(w, "["+tc.events+"]")
					return
				}
				fmt.Fprint(w, "[]")
			}))
			defer srv.Close()
			c := New(srv.URL, "")
			c.limiter = newTokenBucket(100, 100)
			c.cfg.RequireScheduleHead = true
			s, err := c.AutomergeState(t.Context(), "o", "r", 1)
			if err != nil || s.ForHead(tc.head) != tc.want {
				t.Fatalf("schedule %+v, error %v, want eligible=%v", s, err, tc.want)
			}
		})
	}
}

func TestAutomergeStateReadsPastShortTimelinePage(t *testing.T) {
	scheduledAt := time.Date(2026, 12, 20, 19, 25, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var comments []timelineComment
		switch r.URL.Query().Get("page") {
		case "1":
			comments = make([]timelineComment, issuePageLimit-1)
			for i := range comments {
				comments[i] = timelineComment{ID: int64(i + 1), Type: "comment"}
			}
		case "2":
			comments = []timelineComment{{ID: 62, Type: "pull_scheduled_merge", CreatedAt: scheduledAt}}
		case "3":
			comments = []timelineComment{}
		default:
			t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
		}
		if err := json.NewEncoder(w).Encode(comments); err != nil {
			t.Fatal(err)
		}
	}))
	defer srv.Close()

	state, err := New(srv.URL, "token").AutomergeState(context.Background(), "o", "r", 7)
	if err != nil {
		t.Fatalf("AutomergeState: %v", err)
	}
	if !state.Scheduled || !state.UpdatedAt.Equal(scheduledAt) {
		t.Fatalf("state = %#v, want the schedule on page 2", state)
	}
}

func TestCancellationAfterShortTimelinePage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
		case "2":
			fmt.Fprint(w, `[{"id":2,"type":"pull_cancel_scheduled_merge"}]`)
		default:
			fmt.Fprint(w, "[]")
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	state, err := c.AutomergeState(t.Context(), "o", "r", 1)
	if err != nil || state.Scheduled {
		t.Fatalf("expected cancellation, got %+v, %v", state, err)
	}
}

func TestLatestCommitStatusPaginates(t *testing.T) {
	wantTime := time.Date(2026, 7, 17, 10, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/commits/abc123/statuses" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		w.Header().Set("X-Total-Count", "51")
		switch r.URL.Query().Get("page") {
		case "1":
			statuses := make([]CommitStatus, issuePageLimit)
			for i := range statuses {
				statuses[i] = CommitStatus{ID: int64(i + 1), Context: "other"}
			}
			if err := json.NewEncoder(w).Encode(statuses); err != nil {
				t.Fatal(err)
			}
		case "2":
			if err := json.NewEncoder(w).Encode([]CommitStatus{{
				ID:          51,
				Status:      "error",
				Description: "merge queue: PR rejected",
				Context:     "merge-queue",
				CreatedAt:   wantTime,
			}}); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	status, ok, err := c.LatestCommitStatus(context.Background(), "o", "r", "abc123", "merge-queue")
	if err != nil {
		t.Fatalf("LatestCommitStatus: %v", err)
	}
	if !ok || status.Status != "error" || !status.CreatedAt.Equal(wantTime) {
		t.Fatalf("status = %#v, ok = %v", status, ok)
	}
}

func TestReadFileUsesRawEndpointAndRef(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if r.URL.Path != "/api/v1/repos/o/r/raw/.shunt.yml" {
			t.Errorf("path = %s, want /api/v1/repos/o/r/raw/.shunt.yml", r.URL.Path)
		}
		if got := r.URL.Query().Get("ref"); got != "main" {
			t.Errorf("ref = %q, want main", got)
		}
		_, _ = w.Write([]byte("max_batch: 3\n"))
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	got, err := c.ReadFile(context.Background(), "o", "r", "main", ".shunt.yml")
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(got) != "max_batch: 3\n" {
		t.Fatalf("ReadFile = %q", got)
	}
}

func TestReadFileReturnsErrNotFound(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()

	c := New(srv.URL, "token")
	_, err := c.ReadFile(context.Background(), "o", "r", "main", ".shunt.yml")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("ReadFile error = %v, want ErrNotFound", err)
	}
}

func TestUpsertCommentCreatesWhenMarkerIsMissing(t *testing.T) {
	var posted map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			if got := r.URL.Query().Get("limit"); got != "50" {
				t.Errorf("limit = %q, want 50", got)
			}
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			if err := json.NewDecoder(r.Body).Decode(&posted); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker -->\nbody"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if got := posted["body"]; got != "<!-- marker -->\nbody" {
		t.Fatalf("posted body = %q", got)
	}
}

func TestUpsertCommentEditsExistingBotComment(t *testing.T) {
	var patched map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			w.Header().Set("X-Total-Count", "1")
			_, _ = w.Write([]byte(`[{"id":42,"body":"<!-- marker --> old","user":{"username":"mq-bot"}}]`))
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/repos/o/r/issues/comments/42":
			if err := json.NewDecoder(r.Body).Decode(&patched); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker --> new"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if got := patched["body"]; got != "<!-- marker --> new" {
		t.Fatalf("patched body = %q", got)
	}
}

func TestUpsertCommentDoesNotEditAnotherUsersMarker(t *testing.T) {
	var sawPatch bool
	var posted map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			w.Header().Set("X-Total-Count", "1")
			_, _ = w.Write([]byte(`[{"id":42,"body":"<!-- marker --> old","user":{"username":"someone-else"}}]`))
		case r.Method == http.MethodPatch && strings.Contains(r.URL.Path, "/issues/comments/42"):
			sawPatch = true
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			if err := json.NewDecoder(r.Body).Decode(&posted); err != nil {
				t.Errorf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker --> new"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if sawPatch {
		t.Fatal("UpsertComment patched another user's marker comment")
	}
	if got := posted["body"]; got != "<!-- marker --> new" {
		t.Fatalf("posted body = %q", got)
	}
}

func TestCountedCommentPages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		size   int
		strict bool
		next   bool
		badID  int64
	}{
		{"full", 50, false, false, -1},
		{"oversized", 51, false, false, -1},
		{"strict probe", 50, true, false, -1},
		{"conflicting link", 50, false, true, -1},
		{"missing ID", 2, false, false, 0},
		{"duplicate ID", 2, false, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := make([]IssueComment, tc.size)
			for i := range rows {
				rows[i].ID = int64(i + 1)
			}
			if tc.badID >= 0 {
				rows[tc.size-1].ID = tc.badID
			} else {
				rows[tc.size-1].Body = "marker"
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Errorf("unexpected write: %s", r.Method)
				}
				w.Header().Set("X-Total-Count", strconv.Itoa(tc.size))
				if tc.next {
					w.Header().Set("Link", `<?page=2>; rel="next"`)
				}
				if err := json.NewEncoder(w).Encode(rows); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			c := New(srv.URL, "token")
			c.cfg.StrictPagination = tc.strict
			c.limiter = newTokenBucket(100, 100)
			err := c.UpsertComment(t.Context(), "o", "r", 1, "marker", "", "marker")
			if (err != nil) != (tc.strict || tc.next || tc.badID >= 0) {
				t.Fatalf("unexpected comment result: %v", err)
			}
		})
	}
}

func TestUpsertCommentFindsMarkerOnLaterPage(t *testing.T) {
	var patched map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/o/r/issues/7/comments":
			switch r.URL.Query().Get("page") {
			case "1":
				comments := make([]IssueComment, issuePageLimit)
				for i := range comments {
					comments[i].ID = int64(i + 1)
					comments[i].Body = "unrelated"
				}
				if err := json.NewEncoder(w).Encode(comments); err != nil {
					t.Fatal(err)
				}
			case "2":
				_, _ = w.Write([]byte(`[{"id":99,"body":"<!-- marker --> old","user":{"username":"mq-bot"}}]`))
			case "3":
				fmt.Fprint(w, "[]")
			default:
				t.Fatalf("unexpected page %q", r.URL.Query().Get("page"))
			}
		case r.Method == http.MethodPatch && r.URL.Path == "/api/v1/repos/o/r/issues/comments/99":
			if err := json.NewDecoder(r.Body).Decode(&patched); err != nil {
				t.Fatalf("decode body: %v", err)
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.String())
		}
	}))
	defer srv.Close()

	c := New(srv.URL, "token")
	if err := c.UpsertComment(context.Background(), "o", "r", 7, "<!-- marker -->", "mq-bot", "<!-- marker --> new"); err != nil {
		t.Fatalf("UpsertComment: %v", err)
	}
	if got := patched["body"]; got != "<!-- marker --> new" {
		t.Fatalf("patched body = %q", got)
	}
}

func TestRunStatusAggregatesNewestMatchingTaskRun(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "running"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 7, WorkflowID: "ci.yaml", Status: "success"},
	}}
	c := newRunStatusTestClient(t, payload)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("RunStatus = %q, want running", status)
	}
}

func TestRunStatusFailsIfAnyNewestMatchingTaskFails(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "running"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "failure"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 7, WorkflowID: "ci.yaml", Status: "success"},
	}}
	c := newRunStatusTestClient(t, payload)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "failure" {
		t.Fatalf("RunStatus = %q, want failure", status)
	}
}

func TestRunStatusSucceedsWhenNewestMatchingTasksAreTerminalGreen(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "skipped"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		{HeadSHA: "other", HeadBranch: "mq/main/staging", RunNumber: 9, WorkflowID: "ci.yaml", Status: "running"},
	}}
	c := newRunStatusTestClient(t, payload)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" {
		t.Fatalf("RunStatus = %q, want success", status)
	}
}

func TestRunStatusFailsWhenAnyLatestMatchingWorkflowFails(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 9, WorkflowID: "gate.yaml", Status: "failure"},
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
		tasksResponse{},
	)
	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "failure" {
		t.Fatalf("RunStatus = %q, want failure", status)
	}
}

func TestRunStatusWaitsForWorkflowWithoutStatus(t *testing.T) {
	status := aggregateMatchingRuns([]workflowRun{
		{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 9, WorkflowID: "gate.yaml"},
		{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "success"},
	}, "sha", "mq/main/staging")
	if status != "" {
		t.Fatalf("aggregateMatchingRuns = %q, want empty status", status)
	}
}

func TestRunStatusUsesRunAggregateBeforeMaterializedTaskRows(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "running"},
		}},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("RunStatus = %q, want running", status)
	}
}

func TestRunStatusWaitsWhenRunEndpointHasNoMatchingRun(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "other", PrettyRef: "mq/main/staging", IndexInRepo: 9, WorkflowID: "ci.yaml", Status: "success"},
		}},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "" {
		t.Fatalf("RunStatus = %q, want wait/unknown", status)
	}
}

func TestRunStatusReadsPaginatedRuns(t *testing.T) {
	firstPage := make([]workflowRun, runPageLimit)
	for i := range firstPage {
		firstPage[i] = workflowRun{CommitSHA: "other", PrettyRef: "mq/main/staging", IndexInRepo: i + 1, WorkflowID: "ci.yaml", Status: "success"}
	}
	c := newRunStatusPagedDualEndpointClient(t,
		[]runsResponse{
			{WorkflowRuns: firstPage},
			{WorkflowRuns: []workflowRun{
				{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: runPageLimit + 1, WorkflowID: "ci.yaml", Status: "running"},
			}},
		},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("RunStatus = %q, want running from paginated run", status)
	}
}

func TestRunStatusReadsPaginatedTasks(t *testing.T) {
	firstPage := make([]workflowTask, taskPageLimit)
	for i := range firstPage {
		firstPage[i] = workflowTask{HeadSHA: "other", HeadBranch: "mq/main/staging", RunNumber: 9, WorkflowID: "ci.yaml", Status: "success"}
	}
	c := newRunStatusPagedTestClient(t,
		tasksResponse{WorkflowRuns: firstPage},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success"},
		}},
	)

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" {
		t.Fatalf("RunStatus = %q, want success", status)
	}
}

func TestRunTargetURLReturnsNewestMatchingHTMLURL(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/8"},
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 7, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/7"},
		{HeadSHA: "other", HeadBranch: "mq/main/staging", RunNumber: 9, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/9"},
	}}
	c := newRunStatusTestClient(t, payload)

	u, err := c.RunTargetURL(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if u != "https://forge/o/r/actions/runs/8" {
		t.Fatalf("RunTargetURL = %q, want newest matching run URL", u)
	}
}

func TestRunTargetURLUsesRunAggregateURL(t *testing.T) {
	c := newRunStatusDualEndpointClient(t,
		runsResponse{WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/runs/8"},
		}},
		tasksResponse{WorkflowRuns: []workflowTask{
			{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success", HTMLURL: "https://forge/o/r/actions/tasks/8"},
		}},
	)

	u, err := c.RunTargetURL(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if u != "https://forge/o/r/actions/runs/8" {
		t.Fatalf("RunTargetURL = %q, want run aggregate URL", u)
	}
}

func TestRunTargetURLFallsBackToTargetURL(t *testing.T) {
	payload := tasksResponse{WorkflowRuns: []workflowTask{
		{HeadSHA: "sha", HeadBranch: "mq/main/staging", RunNumber: 8, WorkflowID: "ci.yaml", Status: "success", TargetURL: "https://forge/o/r/actions/runs/8"},
	}}
	c := newRunStatusTestClient(t, payload)

	u, err := c.RunTargetURL(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if u != "https://forge/o/r/actions/runs/8" {
		t.Fatalf("RunTargetURL = %q, want target URL", u)
	}
}

func newRunStatusTestClient(t *testing.T, payload tasksResponse) *Client {
	t.Helper()
	if payload.TotalCount == 0 {
		payload.TotalCount = len(payload.WorkflowRuns)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/v1/repos/o/r/actions/tasks" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if emptyActionPage(w, r) {
			return
		}
		if err := json.NewEncoder(w).Encode(payload); err != nil {
			t.Fatal(err)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func newRunStatusDualEndpointClient(t *testing.T, runs runsResponse, tasks tasksResponse) *Client {
	t.Helper()
	if runs.TotalCount == 0 {
		runs.TotalCount = len(runs.WorkflowRuns)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			if emptyActionPage(w, r) {
				return
			}
			if err := json.NewEncoder(w).Encode(runs); err != nil {
				t.Fatal(err)
			}
		case "/api/v1/repos/o/r/actions/tasks":
			if emptyActionPage(w, r) {
				return
			}
			if err := json.NewEncoder(w).Encode(tasks); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func newRunStatusPagedDualEndpointClient(t *testing.T, runs []runsResponse, tasks tasksResponse) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			page := r.URL.Query().Get("page")
			if page == "" {
				page = "1"
			}
			pageNum, err := strconv.Atoi(page)
			if err != nil {
				t.Fatalf("invalid page %q", page)
			}
			idx := pageNum - 1
			if idx < 0 || idx >= len(runs) {
				if err := json.NewEncoder(w).Encode(runsResponse{WorkflowRuns: []workflowRun{}}); err != nil {
					t.Fatal(err)
				}
				return
			}
			if err := json.NewEncoder(w).Encode(runs[idx]); err != nil {
				t.Fatal(err)
			}
		case "/api/v1/repos/o/r/actions/tasks":
			if err := json.NewEncoder(w).Encode(tasks); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func newRunStatusPagedTestClient(t *testing.T, pages ...tasksResponse) *Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.URL.Path != "/api/v1/repos/o/r/actions/tasks" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		page := r.URL.Query().Get("page")
		number, err := strconv.Atoi(page)
		if err != nil || number < 1 {
			t.Errorf("invalid page %s", page)
			return
		}
		index := number - 1
		if index == len(pages) {
			fmt.Fprint(w, `{"workflow_runs":[]}`)
			return
		}
		if index >= len(pages) {
			t.Fatalf("unexpected page %s", page)
		}
		if err := json.NewEncoder(w).Encode(pages[index]); err != nil {
			t.Fatal(err)
		}
	}))
	t.Cleanup(srv.Close)
	return New(srv.URL, "token")
}

func TestRunStatusAsksForTheCommitsRunsOnly(t *testing.T) {
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/o/r/actions/runs" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		requests++
		if got := r.URL.Query().Get("head_sha"); got != "sha" {
			t.Fatalf("head_sha = %q, want sha", got)
		}
		if emptyActionPage(w, r) {
			return
		}
		_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, WorkflowID: "ci.yaml", Status: "success"},
			{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 7, WorkflowID: "ci.yaml", Status: "failure"},
		}})
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "token")

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" || requests != 2 {
		t.Fatalf("RunStatus = %q after %d requests, want success after the filtered page and one terminal probe", status, requests)
	}
}

func TestRunStatusWalksAllRunsWhenTheForgeIgnoresTheFilter(t *testing.T) {
	var pages []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages = append(pages, r.URL.RawQuery)
		runs := []workflowRun{}
		if r.URL.Query().Get("page") == "1" {
			runs = append(runs, workflowRun{CommitSHA: "other", PrettyRef: "mq/main/staging", IndexInRepo: 9, Status: "running"}, workflowRun{CommitSHA: "sha", PrettyRef: "mq/main/staging", IndexInRepo: 8, Status: "success"})
		}
		_ = json.NewEncoder(w).Encode(runsResponse{WorkflowRuns: runs})
	}))
	t.Cleanup(srv.Close)
	c := New(srv.URL, "token")

	status, err := c.RunStatus(context.Background(), "o", "r", "sha", "mq/main/staging")
	if err != nil {
		t.Fatal(err)
	}
	if status != "success" || len(pages) != 2 {
		t.Fatalf("RunStatus = %q after requests %v, want success after the filtered page and empty terminal page", status, pages)
	}
}

func TestGateNeedsAnActualSuccess(t *testing.T) {
	run := workflowRun{CommitSHA: "sha", PrettyRef: "stage", WorkflowID: "ci", Status: "skipped"}
	if got := aggregateMatchingRuns([]workflowRun{run}, "sha", "stage"); got == "success" {
		t.Error("skipped workflow released staging")
	}
	tasks := []workflowTask{{HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "ci", RunNumber: 2, Status: "skipped"}}
	c := newRunStatusTestClient(t, tasksResponse{WorkflowRuns: tasks})
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got == "success" {
		t.Errorf("skipped task: %q, %v", got, err)
	}
	tasks[0].Status = "success"
	tasks = append(tasks, workflowTask{HeadSHA: "sha", HeadBranch: "stage", WorkflowID: "lint", RunNumber: 1, Status: "failure"})
	c = newRunStatusTestClient(t, tasksResponse{WorkflowRuns: tasks})
	if got, err := c.RunStatus(t.Context(), "o", "r", "sha", "stage"); err != nil || got != "failure" {
		t.Errorf("failed sibling workflow: %q, %v", got, err)
	}
}

func TestGateFailurePrecedence(t *testing.T) {
	for _, statuses := range [][]string{{"error", "failure"}, {"failure", "error"}, {"cancelled", "error", "failure"}} {
		if got := gateStatus(statuses); got != "failure" {
			t.Fatalf("gateStatus(%v) = %q", statuses, got)
		}
	}
	if got := gateStatus([]string{"cancelled", "error"}); got != "error" {
		t.Fatalf("error masked by cancellation: %q", got)
	}
}

func TestRequiredPolicyEquivalence(t *testing.T) {
	policy := func(workflows, jobs string) string {
		t.Helper()
		r, err := ParseRequiredChecks(workflows, jobs)
		if err != nil {
			t.Fatal(err)
		}
		return r.policy
	}
	base := policy("lint,build", "build:test,build:vet")
	if base != policy("build, lint,lint", "build:vet, build: test,build:test") || base != policy("lint", "build:test,build:vet") {
		t.Fatal("equivalent requirements invalidate the checkpoint")
	}
	if base == policy("lint,build", "lint:test,build:vet") {
		t.Fatal("changed workflow accepted")
	}
}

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
			{HeadSHA: "sha", HeadBranch: "stage", RunNumber: 1, WorkflowID: "build", Status: status, HTMLURL: "job/" + r.URL.Query().Get("page")},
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

func TestRequiredJobCannotReuseOldAttempt(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/jobs") {
			fmt.Fprint(w, `[{"run_id":7,"name":"lint","attempt":1,"status":"success"},{"run_id":7,"name":"build","attempt":2,"status":"success"}]`)
			return
		}
		if emptyActionPage(w, r) {
			return
		}
		fmt.Fprint(w, `{"total_count":1,"workflow_runs":[{"id":7,"index_in_repo":1,"workflow_id":"check","prettyref":"stage","commit_sha":"tip","event":"push","status":"success"}]}`)
	}))
	defer srv.Close()
	cfg := DefaultConfig()
	cfg.Required, _ = ParseRequiredChecks("", "check:lint")
	c, err := NewWithConfig(srv.URL, "test", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if status, err := c.RunStatus(t.Context(), "org", "repo", "tip", "stage"); err != nil || status == "success" {
		t.Fatalf("stale job: %q %v", status, err)
	}
}

func TestGateAlternatives(t *testing.T) {
	for _, tc := range []struct {
		full, fast, other, job string
		pass                   bool
	}{
		{"success", "failure", "success", "skipped", true},
		{"skipped", "success", "success", "success", true},
		{"skipped", "success", "success", "skipped", false},
		{"running", "success", "failure", "success", false},
		{"success", "success", "skipped", "success", false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/jobs") {
				fmt.Fprintf(w, `[{"run_id":2,"attempt":1,"name":"a","status":"success"},{"run_id":2,"attempt":1,"name":"b","status":%q}]`, tc.job)
				return
			}
			var runs []workflowRun
			for i, id := range []string{"full", "fast", "other"} {
				runs = append(runs, workflowRun{ID: int64(i + 1), IndexInRepo: i + 1, WorkflowID: id, Event: "push",
					CommitSHA: "tip", PrettyRef: "stage", Status: []string{tc.full, tc.fast, tc.other}[i]})
			}
			if emptyActionPage(w, r) {
				return
			}
			_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: len(runs), WorkflowRuns: runs})
		}))
		cfg := DefaultConfig()
		required, _ := ParseRequiredChecks("other", "")
		cfg.Required, _ = required.WithAlternatives("full|fast:a,fast:b")
		c, err := NewWithConfig(srv.URL, "test", cfg)
		if err != nil {
			t.Fatal(err)
		}
		status, err := c.RunStatus(t.Context(), "org", "repo", "tip", "stage")
		srv.Close()
		if err != nil || (status == "success") != tc.pass {
			t.Errorf("%+v: %q %v", tc, status, err)
		}
	}
}

func TestScheduleActorAndHead(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, tc := range []struct {
		actor, last string
		want        bool
	}{
		{"alice", "", true},
		{"bot", "", true},
		{"member", "", true},
		{"outsider", "", false},
		{"", "", false},
		{"alice", "pull_cancel_scheduled_merge", false},
		{"alice", "pull_push", false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/teams/7/members/member") {
				w.WriteHeader(204)
				return
			}
			if !strings.HasSuffix(r.URL.Path, "/timeline") {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("page") != "1" {
				fmt.Fprint(w, "[]")
				return
			}
			now := time.Now().UTC()
			events := []timelineComment{{ID: 1, Type: "pull_push", CreatedAt: now, Body: fmt.Sprintf(`{"commit_ids":[%q]}`, sha)},
				{ID: 2, Type: "pull_scheduled_merge", CreatedAt: now}}
			events[1].User.Login = tc.actor
			if tc.last != "" {
				events = append(events, timelineComment{ID: 3, Type: tc.last, CreatedAt: now})
			}
			_ = json.NewEncoder(w).Encode(events)
		}))
		cfg := DefaultConfig()
		cfg.RatePerSecond, cfg.RateBurst = 100, 100
		cfg.ScheduleActors, _ = ParseScheduleActors(`{"org/app@main":{"users":["alice"],"bots":["bot"],"teams":[7]}}`)
		c, err := NewWithConfig(srv.URL, "test", cfg)
		if err != nil {
			t.Fatal(err)
		}
		state, err := c.ScheduleForBase(t.Context(), "org", "app", "main", 1)
		srv.Close()
		if err != nil || state.ForHead(sha) != tc.want || state.ForHead("changed") {
			t.Fatalf("%+v: %+v %v", tc, state, err)
		}
	}
}

func TestAlternativeOutcomes(t *testing.T) {
	for _, tc := range []struct{ a, b, want string }{
		{"running", "failure", "running"},
		{"failure", "failure", "failure"},
		{"failure", "error", "error"},
		{"failure", "cancelled", "cancelled"},
		{"skipped", "failure", ""},
		{"success", "running", "success"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if emptyActionPage(w, r) {
				return
			}
			_ = json.NewEncoder(w).Encode(runsResponse{TotalCount: 2, WorkflowRuns: []workflowRun{
				{ID: 1, IndexInRepo: 1, WorkflowID: "a", Event: "push", CommitSHA: "tip", PrettyRef: "stage", Status: tc.a},
				{ID: 2, IndexInRepo: 2, WorkflowID: "b", Event: "push", CommitSHA: "tip", PrettyRef: "stage", Status: tc.b},
			}})
		}))
		cfg := DefaultConfig()
		cfg.Required, _ = cfg.Required.WithAlternatives("a|b")
		c, err := NewWithConfig(srv.URL, "test", cfg)
		if err != nil {
			t.Fatal(err)
		}
		got, err := c.RunStatus(t.Context(), "org", "app", "tip", "stage")
		srv.Close()
		if err != nil || got != tc.want {
			t.Errorf("%+v: got %q, %v", tc, got, err)
		}
	}
}

func TestMeasuredRuntimeExcludesQueueDelay(t *testing.T) {
	var d time.Duration
	measureRuns(WithRunTime(t.Context(), &d), map[string]workflowRun{
		"done":    {Started: json.RawMessage(`"2025-01-01T00:01:00Z"`), Stopped: json.RawMessage(`"2025-01-01T00:01:07Z"`)},
		"missing": {},
	})
	if d != 7*time.Second {
		t.Fatal(d)
	}
}

func TestStageBusyChecksAllPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("branch") != "stage" {
			t.Error("missing branch filter")
		}
		if r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `{"total_count":2,"workflow_runs":[{"id":1,"prettyref":"stage","commit_sha":"tip","status":"success"}]}`)
			return
		}
		fmt.Fprint(w, `{"total_count":2,"workflow_runs":[{"id":2,"prettyref":"stage","commit_sha":"tip","status":"running"}]}`)
	}))
	defer srv.Close()
	c := New(srv.URL, "test")
	if busy, err := c.StageBusy(t.Context(), "org", "app", "stage", ""); err != nil || !busy {
		t.Fatalf("missed running workflow: %v %v", busy, err)
	}
}

func TestTimelinePageLocalCounts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		first  string
		last   string
		queued bool
	}{
		{"late schedule", "comment", "pull_scheduled_merge", true},
		{"rescheduled", "pull_cancel_scheduled_merge", "pull_scheduled_merge", true},
		{"cancelled", "pull_scheduled_merge", "pull_cancel_scheduled_merge", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var events []timelineComment
				switch r.URL.Query().Get("page") {
				case "1":
					for i := 1; i <= issuePageLimit; i++ {
						events = append(events, timelineComment{ID: int64(i), Type: "comment"})
					}
					events[10].Type = tc.first
				case "2":
					events = []timelineComment{{ID: 51, Type: "comment"}, {ID: 52, Type: tc.last}, {ID: 53, Type: "comment"}}
				default:
					if tc.queued {
						events = []timelineComment{}
					}
				}
				w.Header().Set("X-Total-Count", strconv.Itoa(len(events)))
				if err := json.NewEncoder(w).Encode(events); err != nil {
					t.Error(err)
				}
			}))
			defer srv.Close()
			state, err := New(srv.URL, "token").AutomergeState(t.Context(), "o", "r", 1)
			if err != nil || state.Scheduled != tc.queued {
				t.Fatalf("scheduled = %v, want %v, err = %v", state.Scheduled, tc.queued, err)
			}
		})
	}
}

func TestMissingAdvertisedTimelinePage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "1" {
			w.Header().Set("Link", `<?page=2>; rel="next"`)
			w.Header().Set("X-Total-Count", "1")
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
			return
		}
		w.Header().Set("X-Total-Count", "0")
		fmt.Fprint(w, "null")
	}))
	defer srv.Close()
	if state, err := New(srv.URL, "token").AutomergeState(t.Context(), "o", "r", 1); err == nil || state.Scheduled {
		t.Fatalf("accepted incomplete timeline: %+v, %v", state, err)
	}
}

func TestTimelineTotalFirstReportedOnLaterPage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			w.Header().Set("X-Total-Count", "1")
			fmt.Fprint(w, `[{"id":1,"type":"comment"}]`)
		case "2":
			w.Header().Set("X-Total-Count", "3")
			fmt.Fprint(w, `[{"id":2,"type":"pull_scheduled_merge"}]`)
		default:
			fmt.Fprint(w, "[]")
		}
	}))
	defer srv.Close()
	if state, err := New(srv.URL, "token").AutomergeState(t.Context(), "o", "r", 1); err == nil || state.Scheduled {
		t.Fatalf("accepted truncated timeline: %+v, %v", state, err)
	}
}
