package engine

import (
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

// The second leaf passed with both PRs from the first leaf in its baseline.
func readyPrefix() (*Engine, *mock) {
	m := newMock(-1, 1, 2, 3)
	m.beforeGetPR = func(int) { m.advanceNative() }
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "staging"}, m, m)
	e.rootAnchor["run"] = "anchor-main"
	e.trees["run"] = &bisectionTree{held: []heldLeaf{
		{outcome: "success", batch: &activeBatch{runID: "run", prs: []forge.PullRequest{*m.prs[1], *m.prs[2]}}},
		{outcome: "success", batch: &activeBatch{runID: "run", prs: []forge.PullRequest{*m.prs[3]}}},
	}}
	return e, m
}

func TestFinalizationRetestsDependentLeaf(t *testing.T) {
	for _, scenario := range []string{"approval withdrawn", "base advanced", "different head merged"} {
		t.Run(scenario, func(t *testing.T) {
			e, m := readyPrefix()
			switch scenario {
			case "approval withdrawn":
				m.protection.RequiredApprovals = 1
				for _, n := range []int{1, 3} {
					m.reviews[n] = []forge.Review{{State: "APPROVED", Official: true}}
				}
			case "different head merged":
				m.prs[2].Head.Sha = "replacement"
				m.prs[2].Merged = true
				m.prs[2].State = "closed"
			}
			if _, err := e.finalizeReadyTree(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !m.prs[1].Merged {
				t.Fatal("first PR did not land")
			}
			if scenario == "base advanced" {
				if !m.prs[2].Merged {
					t.Fatal("second PR did not land")
				}
				m.branchHead = "unrelated-commit"
			}
			if _, err := e.finalizeReadyTree(t.Context()); err != nil {
				t.Fatal(err)
			}
			if m.latestStatus(3).Status == "success" {
				t.Fatal("released PR 3 using a stale baseline")
			}
			for _, group := range e.pending {
				for _, n := range group {
					if n == 3 {
						return
					}
				}
			}
			t.Fatal("PR 3 was not queued for a fresh test")
		})
	}
}

func TestFinalizationVerifiesNativeMergeParent(t *testing.T) {
	e, m := readyPrefix()
	m.beforeNative = func(n int) {
		if n == 1 {
			m.branchHead = "external-commit"
		}
	}
	if _, err := e.finalizeReadyTree(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !m.prs[1].Merged || m.latestStatus(2).Status == "success" || len(e.trees) != 0 {
		t.Fatalf("unexpected merge parent did not stop finalization: %v", m.statuses)
	}
	for _, tr := range e.Transitions() {
		if tr.Kind == "landed" {
			t.Fatalf("reported an unverified merge: %v", tr.PRs)
		}
	}
}

func TestFinalizationContinuesAfterVerifiedMerges(t *testing.T) {
	e, m := readyPrefix()
	for range 2 {
		if _, err := e.finalizeReadyTree(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !m.prs[3].Merged || len(e.pending) != 0 {
		t.Fatalf("merged %v, pending %v", m.merged, e.pending)
	}
}

func TestCheckpointRestoresCachedResult(t *testing.T) {
	m := newMock(2, 1, 2)
	m.beforeGetPR = func(int) { m.advanceNative() }
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "staging", Checkpoint: &memoryCheckpointStore{}}
	for range 8 {
		if err := New(cfg, m, m).Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !m.prs[1].Merged || !m.bounced[2] || len(m.staged) != 2 {
		t.Fatalf("merged %v, bounced %v, staged %v", m.merged, m.bounced, m.staged)
	}
}

func TestCheckpointResumesAfterFirstLeaf(t *testing.T) {
	e, m := readyPrefix()
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	tree := e.trees["run"]
	for i, path := range []string{"r0", "r1"} {
		a := tree.held[i].batch
		a.lineagePath, a.stagingBranch, a.stagingSHA = path, "staging-"+path, "sha-"+path
		tree.accepted = append(tree.accepted, a.prs...)
	}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := New(e.cfg, m, m).Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.merged) != 3 || len(m.staged) != 0 {
		t.Fatalf("merged %v, staged %v", m.merged, m.staged)
	}
}

func TestRestartWhileReleasedLeafIsMerging(t *testing.T) {
	e, m := readyPrefix()
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	m.beforeGetPR = nil
	for i, path := range []string{"r0", "r1"} {
		a := e.trees["run"].held[i].batch
		a.lineagePath, a.stagingBranch, a.stagingSHA = path, "staging-"+path, "sha-"+path
	}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.advanceNative()
	if !m.prs[1].Merged {
		t.Fatal("first PR was not released")
	}
	restarted := New(e.cfg, m, m)
	if err := restarted.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 0 || m.nativePending[2] == "" {
		t.Fatalf("lost the released prefix: staged %v, pending %v", m.staged, m.nativePending)
	}
	for _, event := range restarted.Transitions() {
		if event.Kind == "landed" && len(event.PRs) == 1 && event.PRs[0] == 1 {
			return
		}
	}
	t.Fatal("lost merge confirmation for the first leaf")
}

func TestHeldLeafQueueComment(t *testing.T) {
	e, m := readyPrefix()
	m.beforeGetPR = nil
	for i, want := range []string{"released to forge; waiting for merge", "recovering from merge timeout"} {
		if i == 1 {
			e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
			m.failStatusState, m.failStatusCount = "error", 1
		}
		if _, err := e.finalizeReadyTree(t.Context()); (err != nil) != (i == 1) || m.nativePending[1] == "" || m.failStatusCount != 0 {
			t.Fatalf("step %d: pending=%v err=%v", i, m.nativePending, err)
		}
		states, err := e.queueCommentStatuses(t.Context())
		if err != nil || len(states) != 3 || states[0].state != want || states[1].state != "gate success; waiting for finalization" || states[2].state != states[1].state {
			t.Errorf("want only PR 1 in %q, got %v (%v)", want, states, err)
		}
	}
}

func TestRetargetedPRCannotUseOldGate(t *testing.T) {
	e, m := readyPrefix()
	m.prs[1].Base.Ref = "other"
	prs, err := e.resolve(t.Context(), []int{1})
	if err != nil || len(prs) != 0 {
		t.Errorf("resolved %d retargeted PRs: %v", len(prs), err)
	}
	if _, err := e.finalizeReadyTree(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.merged) != 0 || len(m.statuses) != 0 {
		t.Fatalf("merged %v, statuses %v", m.merged, m.statuses)
	}
}
