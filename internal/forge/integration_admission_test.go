package forge

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/gitops"
)

// TestForgeAdmissionIntegration exercises the admission-gate client calls
// against a real forge on a disposable repository. Unlike mock-driven tests, it
// catches endpoint mismatches (such as a 404 branch protection path parsed as a
// branch name) and response-shape differences on real releases.
func TestForgeAdmissionIntegration(t *testing.T) {
	if os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" || os.Getenv("SHUNT_FORGE_LIVE_WRITE") != "1" {
		t.Skip("set SHUNT_FORGE_INTEGRATION=1 and SHUNT_FORGE_LIVE_WRITE=1 against a disposable repo to run live write integration tests")
	}
	cfg := requireForgeIntegrationConfig(t)
	client := New(cfg.instance, cfg.token)
	ctx := context.Background()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)

	t.Run("merged PR identifies the tested base", func(t *testing.T) {
		repo := "/repos/" + repoPath(cfg.owner, cfg.repo)
		base, topic := "it-base-"+suffix, "it-topic-"+suffix
		branch := map[string]string{"old_branch_name": cfg.base, "new_branch_name": base}
		if err := client.do(ctx, http.MethodPost, repo+"/branches", branch, nil); err != nil {
			t.Fatal(err)
		}
		anchor, err := client.BranchHead(ctx, cfg.owner, cfg.repo, base)
		if err != nil {
			t.Fatal(err)
		}
		file := map[string]string{
			"branch":     base,
			"new_branch": topic,
			"message":    "Add a test file",
			"content":    base64.StdEncoding.EncodeToString([]byte("test\n")),
		}
		if err := client.do(ctx, http.MethodPost, repo+"/contents/"+topic, file, nil); err != nil {
			t.Fatal(err)
		}
		var pr PullRequest
		body := map[string]string{"base": base, "head": topic, "title": "Check merge ancestry"}
		if err := client.do(ctx, http.MethodPost, repo+"/pulls", body, &pr); err != nil {
			t.Fatal(err)
		}
		names := []string{"testing-" + suffix, "merged-" + suffix}
		for _, name := range names {
			if err := client.do(ctx, http.MethodPost, repo+"/labels", map[string]string{"name": name, "color": "#336699"}, nil); err != nil {
				t.Fatal(err)
			}
		}
		syncLabels := func(merged bool, want string) {
			t.Helper()
			if err := client.SyncPRLabels(ctx, cfg.owner, cfg.repo, base, pr.Number, pr.Head.Sha, merged, names, []string{want}); err != nil {
				t.Fatal(err)
			}
			var got []label
			if err := client.do(ctx, http.MethodGet, fmt.Sprintf("%s/issues/%d/labels", repo, pr.Number), nil, &got); err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].Name != want {
				t.Fatalf("PR labels = %v, want %s", got, want)
			}
		}
		syncLabels(false, names[0])
		merge := map[string]string{"Do": "merge", "head_commit_id": pr.Head.Sha}
		// Forgejo computes mergeability asynchronously after opening a PR.
		for attempt := 0; ; attempt++ {
			err := client.do(ctx, http.MethodPost, fmt.Sprintf("%s/pulls/%d/merge", repo, pr.Number), merge, nil)
			if err == nil {
				break
			}
			var status *httpStatusError
			if attempt >= 5 || !errors.As(err, &status) || status.status != http.StatusMethodNotAllowed ||
				!strings.Contains(string(status.body), "Please try again later") {
				t.Fatal(err)
			}
			time.Sleep(250 * time.Millisecond)
		}
		merged, err := client.GetPR(ctx, cfg.owner, cfg.repo, pr.Number)
		if err != nil {
			t.Fatal(err)
		}
		tip, err := client.BranchHead(ctx, cfg.owner, cfg.repo, base)
		if err != nil {
			t.Fatal(err)
		}
		if !merged.Merged || merged.Head.Sha != pr.Head.Sha || merged.MergeCommitSHA != tip || merged.MergeParentSHA != anchor {
			t.Fatalf("merge = %q on %q, want %q on %q", merged.MergeCommitSHA, merged.MergeParentSHA, tip, anchor)
		}
		// The topic starts at the unchanged base, so its tree must match the merge.
		remote := strings.TrimRight(cfg.instance, "/") + "/" + repoPath(cfg.owner, cfg.repo) + ".git"
		st := gitops.NewStager(remote, os.Getenv("SHUNT_FORGE_BOT_USER"), cfg.token, "", "")
		trees, err := st.CommitTrees(ctx, tip, []string{pr.Head.Sha})
		if err != nil {
			t.Fatal(err)
		}
		head, err := st.CommitTrees(ctx, pr.Head.Sha, nil)
		if err != nil || trees[1] != head[0] || trees[1] == tip {
			t.Fatalf("native trees %v, topic %v: %v", trees, head, err)
		}
		t.Logf("verified native Git tree, usable API tree: %t", merged.MergeTreeSHA != "")
		syncLabels(true, names[1])
	})

	t.Run("ProtectedBranch returns rule, review and status check fields", func(t *testing.T) {
		rule := "it-bp-" + suffix
		statusContexts := []string{"ci / unit (pull_request)", "ci / lint (pull_request)", "merge-queue"}
		body := map[string]any{
			"rule_name":                 rule,
			"enable_status_check":       true,
			"status_check_contexts":     statusContexts,
			"required_approvals":        2,
			"block_on_rejected_reviews": true,
		}
		if err := client.do(ctx, http.MethodPost, fmt.Sprintf("/repos/%s/branch_protections", repoPath(cfg.owner, cfg.repo)), body, nil); err != nil {
			t.Fatalf("create branch protection rule: %v", err)
		}
		t.Cleanup(func() {
			p := fmt.Sprintf("/repos/%s/branch_protections/%s", repoPath(cfg.owner, cfg.repo), url.PathEscape(rule))
			if err := client.do(ctx, http.MethodDelete, p, nil, nil); err != nil {
				t.Errorf("cleanup branch protection rule %s: %v", rule, err)
			}
		})

		p, err := client.ProtectedBranch(ctx, cfg.owner, cfg.repo, rule)
		if err != nil {
			t.Fatalf("ProtectedBranch(%s): %v", rule, err)
		}
		if p.RuleName != rule {
			t.Fatalf("ProtectedBranch RuleName = %q, want %q (zero value means rule was not read)", p.RuleName, rule)
		}
		if p.RequiredApprovals != 2 || !p.BlockOnRejectedReviews {
			t.Fatalf("review policy = approvals:%d reject:%v, want approvals:2 reject:true", p.RequiredApprovals, p.BlockOnRejectedReviews)
		}
		if !p.EnableStatusCheck || !slices.Equal(p.StatusCheckContexts, statusContexts) {
			t.Fatalf("status check fields = enabled:%v contexts:%v, want enabled contexts %v", p.EnableStatusCheck, p.StatusCheckContexts, statusContexts)
		}

		absent, err := client.ProtectedBranch(ctx, cfg.owner, cfg.repo, "it-absent-"+suffix)
		if err != nil {
			t.Fatalf("ProtectedBranch(absent): %v", err)
		}
		if absent.RuleName != "" || absent.RequiredApprovals != 0 {
			t.Fatalf("unprotected branch returned a rule: %+v", absent)
		}
	})

	t.Run("topic setup preserves wildcard approvals", func(t *testing.T) {
		base := "it-glob-" + suffix
		body := map[string]any{"rule_name": base + "*", "required_approvals": 2}
		path := "/repos/" + repoPath(cfg.owner, cfg.repo) + "/branch_protections"
		if err := client.do(ctx, http.MethodPost, path, body, nil); err != nil {
			t.Fatal(err)
		}
		changed, err := client.EnsureBranchProtection(ctx, cfg.owner, cfg.repo, base, "merge-queue", "bot")
		rule, readErr := client.ProtectedBranch(ctx, cfg.owner, cfg.repo, base)
		if changed || err == nil || readErr != nil || rule.RuleName != base+"*" || rule.RequiredApprovals != 2 {
			t.Fatalf("changed=%t err=%v effective rule=%q approvals=%d read=%v", changed, err, rule.RuleName, rule.RequiredApprovals, readErr)
		}
	})

	t.Run("CommitStatuses returns latest status per context", func(t *testing.T) {
		var br struct {
			Commit struct {
				ID string `json:"id"`
			} `json:"commit"`
		}
		bp := fmt.Sprintf("/repos/%s/branches/%s", repoPath(cfg.owner, cfg.repo), url.PathEscape(cfg.base))
		if err := client.do(ctx, http.MethodGet, bp, nil, &br); err != nil {
			t.Fatalf("read base branch %s: %v", cfg.base, err)
		}
		if br.Commit.ID == "" {
			t.Fatalf("branch %s has empty commit id", cfg.base)
		}
		ctxA := "it-live/unit-" + suffix
		ctxB := "it-live/other-" + suffix
		if err := client.SetCommitStatus(ctx, cfg.owner, cfg.repo, br.Commit.ID, ctxA, "failure", "first attempt failed", ""); err != nil {
			t.Fatalf("post first status: %v", err)
		}
		if err := client.SetCommitStatus(ctx, cfg.owner, cfg.repo, br.Commit.ID, ctxA, "success", "rerun succeeded", ""); err != nil {
			t.Fatalf("post second status: %v", err)
		}
		if err := client.SetCommitStatus(ctx, cfg.owner, cfg.repo, br.Commit.ID, ctxB, "pending", "other context", ""); err != nil {
			t.Fatalf("post other context status: %v", err)
		}

		statuses, err := client.CommitStatuses(ctx, cfg.owner, cfg.repo, br.Commit.ID)
		if err != nil {
			t.Fatalf("CommitStatuses: %v", err)
		}
		byCtx := map[string][]string{}
		for _, s := range statuses {
			byCtx[s.Context] = append(byCtx[s.Context], s.Status)
		}
		if got := byCtx[ctxA]; len(got) != 1 || got[0] != "success" {
			t.Fatalf("statuses for %s = %v, want single latest success", ctxA, got)
		}
		if got := byCtx[ctxB]; len(got) != 1 || got[0] != "pending" {
			t.Fatalf("statuses for %s = %v, want single pending", ctxB, got)
		}
	})
}
