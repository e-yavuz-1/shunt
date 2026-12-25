package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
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
	instance := os.Getenv("SHUNT_FORGE_INSTANCE")
	token := os.Getenv("SHUNT_FORGE_TOKEN")
	owner := os.Getenv("SHUNT_FORGE_OWNER")
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	cfg := Config{Owner: owner, Repo: repo, Base: "main", BotUser: owner, InstanceURL: instance,
		MergeStyle: "merge", StagingBranch: "mq/main/staging", StatusCtx: "merge-queue"}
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
	}
	// Confirm the forge can read its own pending statuses before scheduling.
	for i, n := range want {
		status, found, err := fc.LatestCommitStatus(ctx, owner, repo, heads[i], cfg.StatusCtx)
		if err != nil || !found || status.Status != "pending" {
			t.Fatalf("PR #%d missing pending status: %v", n, err)
		}
		if i == 0 {
			for range 51 {
				if err := fc.Comment(ctx, owner, repo, n, "Timeline entry"); err != nil {
					t.Fatal(err)
				}
			}
			for page := 1; page <= 2; page++ {
				path := fmt.Sprintf("%s/api/v1/repos/%s/%s/issues/%d/comments?limit=50&page=%d", instance, owner, repo, n, page)
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "token "+token)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				var comments []forge.IssueComment
				err = json.NewDecoder(resp.Body).Decode(&comments)
				resp.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("comment page %d: rows=%d total=%q link=%t", page, len(comments), resp.Header.Get("X-Total-Count"), resp.Header.Get("Link") != "")
			}
			probe, stop := context.WithTimeout(ctx, 5*time.Second)
			defer stop()
			if err := fc.UpsertComment(probe, owner, repo, n, "<!-- probe -->", owner, "<!-- probe --> result"); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := fc.ScheduleAutomerge(ctx, owner, repo, n, cfg.MergeStyle, heads[i]); err != nil {
			t.Fatalf("schedule PR #%d: %v", n, err)
		}
		if i == 0 {
			if ok, err := fc.AutomergeScheduled(ctx, owner, repo, n); err != nil || !ok {
				t.Fatalf("late schedule: %v %v", ok, err)
			}
			if ok, err := fc.CancelAutomerge(ctx, owner, repo, n); err != nil || !ok {
				t.Fatalf("cancel: %v %v", ok, err)
			}
			if ok, err := fc.AutomergeScheduled(ctx, owner, repo, n); err != nil || ok {
				t.Fatalf("late cancellation: %v %v", ok, err)
			}
			if _, err := fc.ScheduleAutomerge(ctx, owner, repo, n, cfg.MergeStyle, heads[i]); err != nil {
				t.Fatal(err)
			}
			if ok, err := fc.AutomergeScheduled(ctx, owner, repo, n); err != nil || !ok {
				t.Fatalf("late reschedule: %v %v", ok, err)
			}
		}
	}
	for {
		if err := e.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if len(e.active) == 0 && len(e.pending) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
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
}
