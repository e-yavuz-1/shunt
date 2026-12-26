package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

// Preserve the production timing for live tests before shortening unit tests.
var liveMergeGrace, liveMergePoll = nativeMergeGrace, nativeMergePoll

// TestNativeBatchIntegration requires an isolated repository with
// independent PRs and a single push workflow matching staging branches.
func TestNativeBatchIntegration(t *testing.T) {
	repo := os.Getenv("SHUNT_BATCH_REPO")
	if repo == "" || os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" || os.Getenv("SHUNT_FORGE_LIVE_WRITE") != "1" {
		t.Skip("requires the disposable batch fixture")
	}
	grace, poll := nativeMergeGrace, nativeMergePoll
	t.Cleanup(func() { nativeMergeGrace, nativeMergePoll = grace, poll })
	nativeMergeGrace, nativeMergePoll = liveMergeGrace, liveMergePoll
	if nativeMergeGrace != 30*time.Second || nativeMergePoll != time.Second {
		t.Errorf("expected production native merge timing, got grace=%v poll=%v", nativeMergeGrace, nativeMergePoll)
	}
	instance := liveCleanupEnv(t, "SHUNT_FORGE_INSTANCE")
	token := liveCleanupEnv(t, "SHUNT_FORGE_TOKEN")
	owner := liveCleanupEnv(t, "SHUNT_FORGE_OWNER")
	count, width, timeout := 3, 3, 3*time.Minute
	split := os.Getenv("SHUNT_BATCH_SPLIT") == "true"
	if os.Getenv("SHUNT_BATCH_LOAD") == "true" {
		count, width, timeout = 44, 4, 25*time.Minute
	} else if split {
		count, width, timeout = 4, 4, 5*time.Minute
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
	ready, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	var heads []string
	for _, n := range want {
		pr, err := fc.GetPR(ctx, owner, repo, n)
		if err != nil || pr.State != "open" || pr.Merged || pr.Head.Sha == "" {
			t.Fatalf("open PR #%d: %v", n, err)
		}
		// Installing branch protection makes Gitea recompute mergeability.
		head := pr.Head.Sha
		for os.Getenv("FORGE") == "gitea" && (pr.Mergeable == nil || !*pr.Mergeable) {
			select {
			case <-ready.Done():
				t.Fatalf("PR #%d not mergeable after branch protection: %v", n, ready.Err())
			case <-time.After(time.Second):
			}
			pr, err = fc.GetPR(ready, owner, repo, n)
			if err != nil || pr.State != "open" || pr.Merged || pr.Head.Sha != head {
				t.Fatalf("recheck PR #%d at %s: %v", n, head, err)
			}
		}
		heads = append(heads, head)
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
		style := cfg.MergeStyle
		if split {
			style = []string{"merge", "squash", "rebase", "merge"}[i]
		}
		if _, err := fc.ScheduleAutomerge(ctx, owner, repo, n, style, heads[i]); err != nil {
			t.Fatalf("schedule PR #%d: %v", n, err)
		}
	}
	if os.Getenv("SHUNT_BATCH_DEFAULT") == "true" {
		cfg.BotUser = liveCleanupEnv(t, "SHUNT_BATCH_BOT")
		verifyDaemon(t, ctx, cfg, liveCleanupEnv(t, "SHUNT_BATCH_TOKEN"), want)
	} else if split {
		if ok, err := fc.CancelAutomerge(ctx, owner, repo, 4); err != nil || !ok {
			t.Fatalf("cancel PR #4: removed=%v err=%v", ok, err)
		}
		verifySplit(t, ctx, e, fc)
		want, heads = want[1:3], heads[1:3]
	} else {
		batch := 0
		for group := range slices.Chunk(want, width) {
			batch++
			verifyBatch(t, ctx, e, group, batch)
		}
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

// Stop the real daemon after the staging gate passes. Its replacement must
// recover the active batch from disk and land it without staging another run.
func verifyDaemon(t *testing.T, ctx context.Context, cfg Config, token string, want []int) {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(liveCleanupEnv(t, "RUNNER_TEMP"), "shunt")
	for _, restart := range []bool{false, true} {
		cmd := exec.CommandContext(ctx, binary)
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "SHUNT_LISTEN=127.0.0.1:0",
			"SHUNT_STATE_PATH=" + filepath.Join(dir, "queue.db"), "SHUNT_INSTANCE=" + cfg.InstanceURL,
			"SHUNT_TOKEN=" + token, "SHUNT_REPO=" + cfg.Owner + "/" + cfg.Repo, "SHUNT_BOT_USER=" + cfg.BotUser,
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var landed []int
		var restored, stopped bool
		logs := json.NewDecoder(out)
		for {
			var entry struct {
				Event  string
				Error  string
				PR     int
				PRs    []int
				Active int `json:"active_batches"`
			}
			if err := logs.Decode(&entry); err != nil {
				break
			}
			t.Logf("daemon restart=%t event=%s error=%s", restart, entry.Event, entry.Error)
			switch entry.Event {
			case "checkpoint_restored":
				restored = entry.Active == 1
			case "gate_success":
				if !restart && slices.Equal(entry.PRs, want) {
					stopped = cmd.Process.Kill() == nil
				}
			case "landed":
				landed = append(landed, entry.PR)
				if restart && len(landed) == len(want) {
					stopped = cmd.Process.Signal(os.Interrupt) == nil
				}
			}
		}
		err = cmd.Wait()
		if !stopped || restart && (err != nil || !restored || !slices.Equal(landed, want)) {
			t.Fatalf("daemon restart=%t restored=%t landed=%v: %v", restart, restored, landed, err)
		}
	}
	t.Logf("restored active batch, native merges %v", want)
}

// The fixture fails any staging commit containing change 1. PR 4 was
// unscheduled before admission and must never reach the runner.
func verifySplit(t *testing.T, ctx context.Context, e *Engine, fc *forge.Client) {
	t.Helper()
	var staged [][]int
	var bounced, landed []int
	for len(landed) < 2 {
		if err := e.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if e.treeHold != "" {
			t.Fatal(e.treeHold)
		}
		for _, tr := range e.Transitions() {
			switch tr.Kind {
			case "staged":
				staged = append(staged, tr.PRs)
			case "bounced":
				bounced = append(bounced, tr.PRs...)
			case "landed":
				landed = append(landed, tr.PRs...)
			}
			if tr.EventID != "" {
				e.AckTransitions([]string{tr.EventID})
			}
		}
		if len(landed) < 2 {
			select {
			case <-ctx.Done():
				t.Fatalf("timeout: staged=%v bounced=%v landed=%v", staged, bounced, landed)
			case <-time.After(time.Second):
			}
		}
	}
	if fmt.Sprint(staged) != "[[1 2 3] [1] [2 3]]" || !slices.Equal(bounced, []int{1}) || !slices.Equal(landed, []int{2, 3}) {
		t.Fatalf("staged=%v bounced=%v landed=%v", staged, bounced, landed)
	}
	for _, n := range []int{1, 4} {
		pr, err := fc.GetPR(ctx, e.cfg.Owner, e.cfg.Repo, n)
		if err != nil || pr.Merged || pr.State != "open" {
			t.Fatalf("expected PR #%d to remain open: %v", n, err)
		}
		state, err := fc.AutomergeState(ctx, e.cfg.Owner, e.cfg.Repo, n)
		if err != nil || state.Scheduled {
			t.Fatalf("PR #%d: state=%+v err=%v", n, state, err)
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

// Observe only the disposable Gitea fixture. Keep these reads separate from
// the queue's rate limiter and report the last negative and first positive read.
func observeGate(ctx context.Context, sha string) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	url := "http://127.0.0.1:3000/api/v1/repos/shuntowner/shunt-batch/actions/runs?head_sha=" + sha
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "token "+os.Getenv("SHUNT_FORGE_TOKEN"))
	var last int64
	for n := 1; ; n++ {
		start := time.Now().UnixMilli()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return
		}
		var page struct {
			Runs []struct {
				Head       string `json:"head_sha"`
				Status     string `json:"status"`
				Conclusion string `json:"conclusion"`
			} `json:"workflow_runs"`
		}
		err = json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK {
			return
		}
		for _, run := range page.Runs {
			if run.Head == sha && run.Status == "completed" && run.Conclusion == "success" {
				fmt.Printf("visible %s %d %d %d\n", sha, last, time.Now().UnixMilli(), n)
				return
			}
		}
		last = start
		select {
		case <-ctx.Done():
			return
		case <-time.After(400 * time.Millisecond):
		}
	}
}

func verifyBatch(t *testing.T, ctx context.Context, e *Engine, want []int, batch int) {
	t.Helper()
	cfg := e.cfg
	start := time.Now()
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
				t.Logf("batch %d: staged after %v", batch, time.Since(start))
				if os.Getenv("SHUNT_TEST_PROFILE") == "1" && cfg.InstanceURL == "http://127.0.0.1:3000" &&
					cfg.Owner == "shuntowner" && cfg.Repo == "shunt-batch" {
					go observeGate(ctx, staged)
				}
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
	t.Logf("batch %d: observed %d merges after %v", batch, len(landed), time.Since(start))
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
