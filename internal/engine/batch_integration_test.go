package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

// TestNativeBatchIntegration requires an isolated repository with three
// independent PRs and a single push workflow matching staging branches.
func TestNativeBatchIntegration(t *testing.T) {
	repo := os.Getenv("SHUNT_BATCH_REPO")
	if repo == "" || os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" || os.Getenv("SHUNT_FORGE_LIVE_WRITE") != "1" {
		t.Skip("requires the disposable batch fixture")
	}
	instance := liveCleanupEnv(t, "SHUNT_FORGE_INSTANCE")
	token := liveCleanupEnv(t, "SHUNT_FORGE_TOKEN")
	owner := liveCleanupEnv(t, "SHUNT_FORGE_OWNER")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cfg := Config{Reports: &Reports{TraceAttempts: 8}, Owner: owner, Repo: repo, Base: "main", BotUser: owner, InstanceURL: instance,
		MergeStyle: "merge", StagingBranch: "mq/main/staging", StatusCtx: "merge-queue", Policy: Policy{VerifyMergeTrees: true}}
	fc := forge.New(instance, token)
	st := gitops.NewStager(instance+"/"+owner+"/"+repo+".git", owner, token, owner, "queue@example.org")
	e := New(cfg, fc, st)
	base, err := fc.BranchHead(ctx, owner, repo, cfg.Base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fc.EnsureBranchProtection(ctx, owner, repo, cfg.Base, cfg.StatusCtx, owner); err != nil {
		t.Fatal(err)
	}
	want := []int{1, 2, 3}
	var heads []string
	for _, n := range want {
		pr, err := fc.GetPR(ctx, owner, repo, n)
		if err != nil || pr.Merged || pr.Head.Sha == "" {
			t.Fatalf("open PR #%d: %v", n, err)
		}
		heads = append(heads, pr.Head.Sha)
		if err := fc.SetCommitStatus(ctx, owner, repo, pr.Head.Sha, cfg.StatusCtx, "pending", "Waiting for the queue", ""); err != nil {
			t.Fatal(err)
		}
		if _, err := fc.ScheduleAutomerge(ctx, owner, repo, n, cfg.MergeStyle, pr.Head.Sha); err != nil {
			t.Fatalf("schedule PR #%d: %v", n, err)
		}
	}
	var staged, branch string
	var landed []int
	gates := 0
	for len(landed) < len(want) {
		if err := e.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if e.treeHold != "" {
			t.Fatal(e.treeHold)
		}
		for _, tr := range e.Transitions() {
			switch tr.Kind {
			case "staged":
				if staged != "" || !slices.Equal(tr.PRs, want) {
					t.Fatalf("unexpected staging: %+v", tr)
				}
				staged, branch = e.active[0].stagingSHA, tr.StagingBranch
			case "gate_success":
				gates++
				if gates != 1 || branch != tr.StagingBranch || !slices.Equal(tr.PRs, want) {
					t.Fatalf("unexpected gate: %+v", tr)
				}
			case "landed":
				if gates != 1 || tr.StagingBranch != branch {
					t.Fatalf("unexpected landing: %+v", tr)
				}
				landed = append(landed, tr.PRs...)
				e.AckTransitions([]string{tr.EventID})
			default:
				t.Fatalf("unexpected transition: %+v", tr)
			}
		}
		if len(landed) < len(want) {
			select {
			case <-ctx.Done():
				t.Fatalf("timed out after %v", landed)
			case <-time.After(time.Second):
			}
		}
	}
	if !slices.Equal(landed, want) || e.stagingSeq != 1 || len(e.pending)+len(e.active) != 0 {
		t.Fatalf("landed %v, attempts %d", landed, e.stagingSeq)
	}
	if len(e.history.Attempts) != 1 {
		t.Fatalf("unexpected attempt count: %d", len(e.history.Attempts))
	}
	page, err := cfg.Reports.History(ctx, e.metricLabels(), HistoryFilter{Verify: true, Attempt: e.history.Attempts[0].ID})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].TreeComparison != "equal" || page.Attempts[0].StagingSHA != staged {
		t.Fatalf("unexpected merge evidence: %v, %v", page, err)
	}
	for i, n := range want {
		pr, err := fc.GetPR(ctx, owner, repo, n)
		if err != nil || !pr.Merged || pr.Head.Sha != heads[i] || pr.Base.Ref != cfg.Base || pr.MergeParentSHA != base {
			t.Fatalf("unexpected native merge for PR #%d: %v", n, err)
		}
		base = pr.MergeCommitSHA
	}
	tip, err := fc.BranchHead(ctx, owner, repo, cfg.Base)
	if err != nil || tip != base {
		t.Fatalf("unexpected base tip %q: %v", tip, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, instance+"/api/v1/repos/"+owner+"/"+repo+"/actions/runs", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "token "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var runs struct {
		Total int `json:"total_count"`
		Runs  []struct {
			SHA        string `json:"commit_sha"`
			Branch     string `json:"prettyref"`
			Status     string `json:"status"`
			Attempt    int    `json:"run_attempt"`
			HeadSHA    string `json:"head_sha"`
			HeadBranch string `json:"head_branch"`
			Conclusion string `json:"conclusion"`
			Event      string `json:"event"`
		} `json:"workflow_runs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&runs); err != nil {
		t.Fatal(err)
	}
	if runs.Total != 1 || len(runs.Runs) != 1 {
		t.Fatalf("unexpected forge runs: %+v", runs)
	}
	run := runs.Runs[0]
	ok := run.SHA == staged && run.Branch == branch && run.Status == "success"
	if os.Getenv("FORGE") == "gitea" {
		ok = run.HeadSHA == staged && run.HeadBranch == branch && run.Event == "push" &&
			run.Status == "completed" && run.Conclusion == "success"
	}
	if !ok || run.Attempt > 1 {
		t.Fatalf("unexpected gate evidence: %+v", run)
	}
	t.Logf("verified staging %s at %s, one green gate and native merges %v", branch, staged, landed)
}
