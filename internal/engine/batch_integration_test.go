package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

// TestNativeBatchIntegration requires an isolated repository with
// independent PRs and a single push workflow matching staging branches.
func TestNativeBatchIntegration(t *testing.T) {
	repo := os.Getenv("SHUNT_BATCH_REPO")
	if repo == "" || os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" || os.Getenv("SHUNT_FORGE_LIVE_WRITE") != "1" {
		t.Skip("requires the disposable batch fixture")
	}
	instance := liveCleanupEnv(t, "SHUNT_FORGE_INSTANCE")
	token := liveCleanupEnv(t, "SHUNT_FORGE_TOKEN")
	owner := liveCleanupEnv(t, "SHUNT_FORGE_OWNER")
	count, width, timeout := 3, 3, 3*time.Minute
	if os.Getenv("SHUNT_BATCH_LOAD") == "true" {
		count, width, timeout = 44, 4, 25*time.Minute
	}
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	cfg := Config{Reports: &Reports{TraceAttempts: count / width}, Owner: owner, Repo: repo, Base: "main", BotUser: owner, InstanceURL: instance,
		MergeStyle: "merge", StagingBranch: "mq/main/staging", StatusCtx: "merge-queue", Policy: Policy{VerifyMergeTrees: true}}
	if count > width {
		cfg.MaxBatch = width
		cfg.Policy.RejectBouncedHeads = true
	}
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
	rule, err := fc.ProtectedBranch(ctx, owner, repo, cfg.Base)
	if err != nil || !rule.EnableStatusCheck || !slices.Contains(rule.StatusCheckContexts, cfg.StatusCtx) {
		t.Fatalf("missing queue protection: %v", err)
	}
	want := make([]int, count)
	for i := range want {
		want[i] = i + 1
	}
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
	}
	// Confirm the forge can read its own pending statuses before scheduling.
	for i, n := range want {
		status, found, err := fc.LatestCommitStatus(ctx, owner, repo, heads[i], cfg.StatusCtx)
		if err != nil || !found || status.Status != "pending" {
			t.Fatalf("PR #%d missing pending status: %v", n, err)
		}
		if _, err := fc.ScheduleAutomerge(ctx, owner, repo, n, cfg.MergeStyle, heads[i]); err != nil {
			t.Fatalf("schedule PR #%d: %v", n, err)
		}
	}
	batch := 0
	for group := range slices.Chunk(want, width) {
		batch++
		verifyBatch(t, ctx, e, group, batch)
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
	if count > width {
		open, err := fc.ListOpenPRs(ctx, owner, repo, "")
		if err != nil || len(open) != 28 {
			t.Fatalf("unexpected remaining PRs: %d, %v", len(open), err)
		}
	}
}

// Push to a different, unscheduled PR while the staging workflow runs.
func updateWaitingBranch(t *testing.T, ctx context.Context, cfg Config, n int) {
	t.Helper()
	url := cfg.InstanceURL + "/api/v1/repos/" + cfg.Owner + "/" + cfg.Repo + "/contents/update"
	body := fmt.Sprintf(`{"branch":"change-%d","message":"Update waiting PR","content":"dXBkYXRl"}`, n)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "token "+liveCleanupEnv(t, "SHUNT_FORGE_TOKEN"))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("update PR #%d: %s", n, resp.Status)
	}
}

func verifyBatch(t *testing.T, ctx context.Context, e *Engine, want []int, batch int) {
	t.Helper()
	cfg := e.cfg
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
				if cfg.MaxBatch > 0 {
					updateWaitingBranch(t, ctx, cfg, 44+batch)
				}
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
	if !slices.Equal(landed, want) || e.stagingSeq != batch || len(e.pending)+len(e.active) != 0 {
		t.Fatalf("landed %v, attempts %d", landed, e.stagingSeq)
	}
	if len(e.history.Attempts) != batch {
		t.Fatalf("unexpected attempt count: %d", len(e.history.Attempts))
	}
	page, err := cfg.Reports.History(ctx, e.metricLabels(), HistoryFilter{Verify: true, Attempt: e.history.Attempts[batch-1].ID})
	if err != nil || len(page.Attempts) != 1 || page.Attempts[0].TreeComparison != "equal" || page.Attempts[0].StagingSHA != staged {
		t.Fatalf("unexpected merge evidence: %v, %v", page, err)
	}
	instance, owner, repo := cfg.InstanceURL, cfg.Owner, cfg.Repo
	token := liveCleanupEnv(t, "SHUNT_FORGE_TOKEN")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, instance+"/api/v1/repos/"+owner+"/"+repo+"/actions/runs?limit=50", nil)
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
	if runs.Total != batch || len(runs.Runs) != batch {
		t.Fatalf("unexpected forge runs: %+v", runs)
	}
	index := -1
	for i, r := range runs.Runs {
		if r.SHA == staged || r.HeadSHA == staged {
			if index >= 0 {
				t.Fatal("duplicate staging run")
			}
			index = i
		}
	}
	if index < 0 {
		t.Fatal("missing staging run")
	}
	run := runs.Runs[index]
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
