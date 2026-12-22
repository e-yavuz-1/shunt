package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
)

type treeForge struct{ *mock }

func (m treeForge) StagingTrees(context.Context, string, string, string, []forge.PullRequest) (map[int]string, error) {
	return map[int]string{1: "tested", 2: "next"}, nil
}

type stagingReader struct {
	*mock
	client *forge.Client
}

func (s stagingReader) StagingTrees(ctx context.Context, owner, repo, sha string, prs []forge.PullRequest) (map[int]string, error) {
	return s.client.StagingTrees(ctx, owner, repo, sha, prs)
}

func TestUnverifiableStagingHistory(t *testing.T) {
	for _, code := range []int{200, 404, 403} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
				fmt.Fprint(w, `{"sha":"wrong","parents":[]}`)
			}))
			defer srv.Close()
			m := newMock(-1, 1, 2)
			cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{VerifyMergeTrees: true}}
			e := New(cfg, stagingReader{m, forge.New(srv.URL, "")}, m)
			drive(e, 1)
			err := e.Reconcile(t.Context())
			if len(m.nativePending) != 0 || len(m.bounced) != 0 {
				t.Fatal("unverified history decided a PR")
			}
			if code == 403 {
				if err == nil || len(e.active) != 1 || len(e.pending) != 0 {
					t.Fatal("permission error should preserve the attempt")
				}
				return
			}
			if len(e.active) != 0 || fmt.Sprint(e.pending) != "[[1 2]]" {
				t.Fatalf("stuck on invalid history: pending=%v err=%v", e.pending, err)
			}
			e.fc = treeForge{m}
			drive(e, 2)
			if m.nativePending[1] == "" || len(m.staged) != 2 {
				t.Fatal("no progress after staging a fresh batch")
			}
		})
	}
}

func TestVerifyMergeTrees(t *testing.T) {
	for _, tree := range []string{"tested", "different", ""} {
		t.Run("tree="+tree, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{VerifyMergeTrees: true}}, treeForge{m}, m)
			drive(e, 2)
			m.advanceNative()
			if !m.prs[1].Merged {
				t.Fatal("first PR was not merged")
			}
			m.prs[1].MergeTreeSHA = tree
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, released := m.nativePending[2]; released != (tree == "tested") {
				t.Fatalf("second PR released=%v with merge tree %q", released, tree)
			}
			if tree != "tested" && len(e.pending) == 0 {
				t.Fatal("did not requeue the unverified suffix")
			}
		})
	}
}

func TestReleaseReadsQueueStatusOnce(t *testing.T) {
	for _, policy := range []Policy{{}, {ExternalMerger: true}, {RejectBouncedHeads: true}} {
		m := newMock(-1, 1)
		e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: policy}, m, m)
		drive(e, 1)
		m.statusReads = 0
		drive(e, 1)
		if m.statusReads != 1 || len(m.merged) != 1 {
			t.Errorf("policy %+v: reads=%d merged=%v", policy, m.statusReads, m.merged)
		}
	}
}

func TestRetryRejectedHead(t *testing.T) {
	m := newMock(1, 1)
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{ExternalMerger: true}}
	e := New(cfg, m, m)
	m.failStatusState, m.failStatusCount = "failure", 2
	drive(e, 2)
	snapshot := e.snapshot()
	e = New(cfg, m, m)
	if err := e.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	m.addPR(2)
	drive(e, 1)
	if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 {
		t.Fatalf("only the unrelated PR should enter staging: %v", m.staged)
	}
	drive(e, 4)
	if m.latestStatus[1].Description != rejectedHead || !m.scheduleLive[1] || len(m.staged) != 2 {
		t.Fatalf("rejection did not survive restart: %v, %v", m.latestStatus, m.staged)
	}
	m.prs[1].Head.Sha = "replacement"
	delete(m.latestStatus, 1)
	drive(e, 1)
	if len(m.staged) != 3 || m.staged[2][0] != 1 {
		t.Fatalf("replacement head not admitted: %v", m.staged)
	}
}

func TestRejectionAlreadyDelivered(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", Policy: Policy{RejectBouncedHeads: true}}, m, m)
	e.pendingRejections = map[string]string{"head-1": "error"}
	m.latestStatus[1] = forge.CommitStatus{Context: "queue", Status: "error", Description: rejectedHead}
	drive(e, 1)
	if len(m.staged)+len(m.statuses)+len(e.pendingRejections) != 0 {
		t.Fatal("replayed a delivered rejection or staged its head")
	}
}

func TestWithdrawnExternalSchedule(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{ExternalMerger: true}}, m, m)
	drive(e, 1)
	m.automerge[1], m.scheduleLive[1] = false, false
	drive(e, 1)
	if m.bounced[1] || isRejection(m.latestStatus[1]) || m.scheduleLive[1] {
		t.Fatalf("withdrawn PR treated as a rejection: %v", m.latestStatus)
	}
	m.automerge[1], m.scheduleLive[1] = true, true
	drive(e, 1)
	if len(m.staged) != 2 {
		t.Fatal("withdrawal prevented a later reschedule")
	}
}

func TestExternalMergerOwnsSchedules(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", Policy: Policy{ExternalMerger: true}}, m, m)
	e.bounceFrom(t.Context(), "", "", 1, "head-1", "failed gate", "failure", "")
	if !m.scheduleLive[1] {
		t.Error("cancelled an external schedule")
	}
	drive(e, 1)
	if len(m.staged) != 0 {
		t.Error("retried a rejected head under the same schedule")
	}
	m.scheduleLive[1] = false
	_ = e.scheduleAutomerge(t.Context(), *m.prs[1])
	if m.scheduleLive[1] {
		t.Error("recreated an external schedule")
	}
}

func TestRejectedHeadNeedsNewCommit(t *testing.T) {
	m := newMock(-1, 1)
	cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{RejectBouncedHeads: true}}
	m.latestStatus[1] = forge.CommitStatus{Context: "queue", Status: "failure", Description: "merge queue: PR rejected"}
	e := New(cfg, m, m)
	drive(e, 1)
	if len(m.staged) != 0 {
		t.Fatal("restaged the rejected head")
	}
	m.prs[1].Head.Sha = "replacement"
	delete(m.latestStatus, 1) // No rejection on the replacement commit.
	drive(e, 1)
	if len(m.staged) != 1 {
		t.Fatal("did not admit the replacement head")
	}
}

func TestRestoreUsesValidatedHead(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot := e.snapshot()
	snapshot.Active[0].Outcome = "success"
	reads := 0
	m.beforeGetPR = func(n int) {
		reads++
		if reads > 1 {
			m.prs[n].Head.Sha = "replacement"
		}
	}
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	if reads != 1 || len(restarted.active) != 1 || restarted.active[0].prs[0].Head.Sha != snapshot.Active[0].PRs[0].HeadSHA {
		t.Fatal("restored gate outcome must stay attached to the validated head")
	}
}

func TestChangedGatePolicyDiscardsCachedPass(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot := e.snapshot()
	snapshot.Active[0].Outcome = "success"
	snapshot.GatePolicy = "old requirements"
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	if len(restarted.active) != 0 {
		t.Fatal("reused gate result from a different policy")
	}
}

func TestRestoreDropsStaleHeldWorkAndKeepsReceipts(t *testing.T) {
	m := newMock(1, 1, 2)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	for range 4 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := e.snapshot()
	if len(snapshot.Trees) != 1 || len(snapshot.Trees[0].Held) != 1 {
		t.Fatal("missing held leaf")
	}
	snapshot.TransitionOutbox = []checkpoint.OutboxTransitionSnapshot{{Kind: "merged", EventID: "receipt", PRs: []int{3}}}
	m.prs[1].Head.Sha = "replacement"
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	if len(restarted.trees) != 0 || len(restarted.outbox) != 1 || restarted.outbox[0].t.EventID != "receipt" {
		t.Fatal("a stale tree must not invalidate terminal receipts")
	}
}

func TestRestoreRetriesTransientRead(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot := e.snapshot()
	restarted := New(e.cfg, m, m)
	m.getPRErrors[1] = 1
	if err := restarted.applySnapshot(t.Context(), snapshot); err == nil {
		t.Fatal("expected read failure")
	}
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil || len(restarted.active) != 1 {
		t.Fatalf("retry: %v", err)
	}
}

func TestMissingGateRetryPreservesAcceptedPrefix(t *testing.T) {
	m := newMock(2, 1, 2, 3)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging"}, m, m)
	for range 7 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(e.active) != 1 || len(m.staged) != 3 || len(m.staged[2]) != 2 {
		t.Fatalf("unexpected frontier: %v", m.staged)
	}
	m.runStatusSet = true
	e.active[0].phaseSince = e.now().Add(-missingGateGrace(0))
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 4 || len(m.staged[3]) != 2 || m.staged[3][0] != 1 || m.staged[3][1] != 2 {
		t.Fatalf("retry lost the tested prefix: %v", m.staged)
	}
}

// A required external check may finish after several reconciles. A new
// candidate must be able to progress without restarting the daemon.
func TestExternalCheckRecoveryOnNewHead(t *testing.T) {
	m := newMock(-1, 1)
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"external/test", "merge-queue"}}
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging"}, m, m)
	for _, state := range []string{"pending", "failure", "", "pending", "success"} {
		if state == "" {
			m.prs[1].Head.Sha = "next"
			m.prStatuses[1] = nil
		} else {
			m.prStatuses[1] = []forge.CommitStatus{{Context: "external/test", Status: state}}
		}
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if state != "success" && len(m.staged) != 0 {
			t.Fatalf("staged before check passed: %q", state)
		}
	}
	if len(e.active) != 1 || e.active[0].prs[0].Head.Sha != "next" {
		t.Fatal("new head did not stage after required check passed")
	}
}

func TestRequiredCheckNeedsExplicitSuccess(t *testing.T) {
	m := newMock(-1, 1)
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"external/test"}}
	m.prStatuses[1] = []forge.CommitStatus{{Context: "external/test"}}
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging"}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 0 {
		t.Fatal("empty check state allowed staging")
	}
}

func TestEmptyCheckpointAfterLeaseTakeover(t *testing.T) {
	e, m := readyPrefix()
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	e.cfg.Lease = &testQueueLease{held: []bool{true}}
	e.durableLease = true
	e.lineageRunID[1] = "run"
	m.runStatus = "running"
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(e.trees) != 0 || len(e.lineageRunID) != 0 || e.rootAnchor["run"] != "" || len(m.merged) > 0 {
		t.Fatalf("stale state after takeover: roots %v, merged %v", e.rootAnchor, m.merged)
	}
}

func TestMergeRetryBudgetRestart(t *testing.T) {
	m := newMock(-1)
	e := New(Config{}, m, m)
	pr := forge.PullRequest{Number: 1}
	pr.Head.Sha = "head"
	for i := 1; i < mergeStrikeCap; i++ {
		e.strikeMergeFailure(pr)
	}
	restarted := New(Config{}, m, m)
	if err := restarted.applySnapshot(t.Context(), e.snapshot().Clone()); err != nil {
		t.Fatal(err)
	}
	if !restarted.strikeMergeFailure(pr) || e.emptyCheckpoint() {
		t.Fatal("lost retry budget after restart")
	}
	pr.Head.Sha = "next"
	if restarted.strikeMergeFailure(pr) {
		t.Fatal("carried retry budget to a new head")
	}
	restarted.observeReady(nil)
	if len(restarted.mergeStrikes) != 0 {
		t.Fatal("kept a strike after queue exit")
	}
}

func TestDeferredConflictRestart(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage"}, m, m)
	e.active = []*activeBatch{{runID: "root", stagingBranch: "stage-root-1-r", prs: []forge.PullRequest{*m.prs[1]}}}
	e.pending = [][]int{{2}}
	e.lineageRunID[2] = "root"
	e.trees["root"] = &bisectionTree{waitFor: 2}
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), e.snapshot().Clone()); err != nil {
		t.Fatal(err)
	}
	if tree := restarted.trees["root"]; tree == nil || tree.waitFor != 2 || len(restarted.unresolvedEarlier("root", 2)) == 0 {
		t.Fatal("lost pending conflict dependency")
	}
}
