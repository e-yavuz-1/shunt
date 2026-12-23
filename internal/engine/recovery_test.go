package engine

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

func TestRecoveryFrontier(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage"}, m, m)
	e.pending = [][]int{{1}, {2}}
	m.getPRErrors[1] = 1
	if _, err := e.startNext(t.Context()); err == nil || fmt.Sprint(e.pending) != "[[1] [2]]" {
		t.Fatalf("read error lost frontier: %v, %v", e.pending, err)
	}
}

func TestRecoveryRestart(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage"}, m, m)
	e.pending = [][]int{{1}, {2}}
	if ok, err := e.startNext(t.Context()); !ok || err != nil {
		t.Fatal(err)
	}
	for i := 1; i < mergeStrikeCap; i++ {
		e.strikeMergeFailure(*m.prs[1])
	}
	next := New(e.cfg, m, m)
	next.applySnapshot(e.snapshot().Clone())
	if fmt.Sprint(next.pending) != "[[1] [2]]" {
		t.Errorf("restore reordered queue: %v", next.pending)
	}
	if !next.strikeMergeFailure(*m.prs[1]) {
		t.Error("restart reset the native merge retry budget")
	}
	m.prs[1].Head.Sha = "new"
	if next.strikeMergeFailure(*m.prs[1]) {
		t.Fatal("new head inherited timeouts")
	}
}

func TestRecoveryAdmission(t *testing.T) {
	for _, reason := range []string{"base", "approval", "empty head", "rejected"} {
		t.Run(reason, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}
			switch reason {
			case "base":
				m.prs[1].Base.Ref = "other"
			case "approval":
				m.protection.RequiredApprovals = 1
			case "empty head":
				m.prs[1].Head.Sha = ""
			case "rejected":
				cfg.RejectBouncedHeads = true
				m.latestStatus[1] = forge.CommitStatus{Context: "queue", Status: "failure", Description: "merge queue: PR rejected"}
			}
			e := New(cfg, m, m)
			e.pending = [][]int{{1}}
			if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 0 {
				t.Fatalf("staged ineligible PR: %v, %v", m.staged, err)
			}
			m.prs[1].Head.Sha = "replacement"
			m.prs[1].Base.Ref = "main"
			m.protection.RequiredApprovals = 0
			delete(m.latestStatus, 1)
			if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
				t.Fatalf("replacement was not admitted: %v, %v", m.staged, err)
			}
		})
	}
}

func TestRecoveryMergedDifferentHead(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage"}, m, m)
	drive(e, 1)
	m.prs[1].Merged = true
	m.prs[1].Head.Sha = "other"
	drive(e, 1)
	if strings.Contains(fmt.Sprint(m.statuses), "head-2:success") {
		t.Fatal("released suffix after a different head merged")
	}
}

func TestRecoveryBounceReadError(t *testing.T) {
	m := newMock(-1, 1)
	m.getPRErrors[1] = 1
	e := New(Config{Base: "main"}, m, m)
	if e.bounce(t.Context(), 1, "head-1", "test", "failure", "") || !m.automerge[1] {
		t.Fatal("cancelled without confirming the head")
	}
}

func TestRecoveryFetch(t *testing.T) {
	dir := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	git("init", "-b", "main")
	git("-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "--allow-empty", "-m", "base")
	for _, ref := range []string{"missing", "moved"} {
		if ref == "moved" {
			git("update-ref", "refs/pull/1/head", "HEAD")
		}
		m := newMock(-1, 1)
		e := New(Config{Base: "main", StagingBranch: "stage"}, m, gitops.NewStager(dir, "", "", "Test", "test@example.org"))
		e.pending = [][]int{{1}}
		if started, err := e.startNext(t.Context()); err == nil || started || !m.automerge[1] || len(e.pending) != 1 {
			t.Errorf("%s ref: started=%v err=%v scheduled=%v pending=%v", ref, started, err, m.automerge[1], e.pending)
		}
	}
}

func TestRecoveryGateDeadline(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatus = "running"
	cfg := Config{Base: "main", StagingBranch: "stage", GateTimeout: time.Minute}
	e := New(cfg, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	drive(e, 2)
	if len(m.staged) != 1 {
		t.Fatal("retried before deadline")
	}
	for range 6 {
		now = now.Add(time.Minute)
		drive(e, 1)
	}
	if len(m.staged) != 4 || len(m.bounced) != 0 || len(m.merged) != 0 {
		t.Fatalf("staged=%v bounced=%v merged=%v", m.staged, m.bounced, m.merged)
	}
	m.runStatus = "success"
	m.beforeGetPR = func(int) { m.advanceNative() }
	drive(e, 1)
	if !strings.Contains(fmt.Sprint(m.statuses), "head-1:success") {
		t.Fatal("ignored a late result on the last attempt")
	}
}

func TestRecoveryExternalMerge(t *testing.T) {
	for _, cached := range []bool{false, true} {
		m := newMock(-1, 1, 2, 3)
		e := New(Config{Base: "main", StagingBranch: "stage", BisectFanout: 2}, m, m)
		e.enqueue([]int{1, 2}, []int{3})
		drive(e, 1)
		if cached {
			e.active[0].outcome = "success"
		}
		m.prs[1].Merged = true
		m.prs[1].State = "closed"
		drive(e, 1)
		if strings.Contains(fmt.Sprint(m.statuses), "head-2:success") {
			t.Errorf("cached=%t: released an unverified suffix", cached)
		}
		for _, batch := range e.active {
			if batch.stagingBranch == m.stagingBranches[1] {
				t.Errorf("cached=%t: kept a speculative batch on the old base", cached)
			}
		}
	}
}

func TestLandingRequiresCurrentSuccess(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, m, m)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); err != nil || len(m.nativePending) != 1 {
		t.Fatalf("first release: %v %v", m.nativePending, err)
	}
	m.advanceNative()
	m.beforeRunStatus = func(sha string) {
		m.runStatus = "success"
		if len(m.batchOf[sha]) == 2 {
			m.runStatus = "failure"
		}
	}
	drive(e, 1)
	if strings.Contains(fmt.Sprint(m.statuses), "head-2:success") {
		t.Fatal("released second PR after a failed rerun")
	}
	drive(e, 3)
	if m.bounced[2] || !m.prs[2].Merged || fmt.Sprint(m.staged) != "[[1 2] [2]]" {
		t.Fatalf("expected a fresh singleton test after failed group rerun: staged=%v bounced=%v merged=%v", m.staged, m.bounced, m.merged)
	}
}

func TestLandingExternalMergeDuringClaim(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, m, m)
	drive(e, 1)
	m.beforeGetPR = func(n int) {
		if n == 1 && m.latestStatus[1].Description == landingClaimDescription {
			m.prs[2].Merged = true
			m.prs[2].State = "closed"
		}
	}
	drive(e, 1)
	if !m.prs[2].Merged || strings.Contains(fmt.Sprint(m.statuses), "head-1:success") {
		t.Fatalf("expected a new test after external merge during claim: statuses=%v", m.statuses)
	}
	drive(e, 3)
	if !m.prs[1].Merged || fmt.Sprint(m.staged) != "[[1 2] [1]]" {
		t.Fatalf("expected first PR to land after retest: staged=%v merged=%v", m.staged, m.merged)
	}
}

func TestLandingDetectsLaterExternalMerge(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		e := New(Config{Base: "main", StagingBranch: "stage", BisectFanout: 2}, m, m)
		if parallel {
			e.enqueue([]int{1}, []int{2})
		}
		drive(e, 1)
		e.active[0].outcome = "success"
		m.prs[2].Merged = true
		m.prs[2].State = "closed"
		drive(e, 1)
		if strings.Contains(fmt.Sprint(m.statuses), "head-1:success") {
			t.Errorf("parallel=%t: released on stale base", parallel)
		}
	}
}

func TestRetargetAfterRelease(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "merge-queue", StagingBranch: "stage"}, m, m)
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if m.prs[1].Merged || m.nativePending[1] != "head-1" {
		t.Fatal("expected a pending native merge")
	}
	m.prs[1].Base.Ref = "other"
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(m.statuses); got != "[head-1:pending head-1:success head-1:error]" {
		t.Fatalf("retargeted PR kept its release: %s", got)
	}
}
