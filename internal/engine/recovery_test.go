package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/metrics"
)

// Forgejo may report each commit's own ID as its tree.
type treeForge struct{ *mock }

func (m treeForge) StagingTrees(_ context.Context, _, _, sha string, prs []forge.PullRequest) (map[int]string, error) {
	trees := make(map[int]string)
	for _, pr := range prs {
		trees[pr.Number] = sha
	}
	return trees, nil
}

type treeStager struct {
	*mock
	mode  string
	reads int
}

func (s *treeStager) CommitTrees(_ context.Context, sha string, heads []string) ([]string, error) {
	s.reads++
	if s.mode == "unavailable" || s.mode == "base unavailable" && sha == "anchor-main" {
		return nil, fmt.Errorf("unavailable")
	}
	if s.mode == "invalid" || s.mode == "native invalid" && sha == "merge-1" {
		return []string{sha}, nil
	}
	if len(heads) > 0 {
		trees := []string{"tree-head-anchor-main"}
		if heads[0] == "head-2" {
			trees[0] = "tree-head-1"
		}
		for _, head := range heads {
			trees = append(trees, "tree-"+head)
		}
		return trees, nil
	}
	if s.mode == "wrong base" && sha == "anchor-main" {
		return []string{"different-base-tree"}, nil
	}
	if s.mode == "different" && sha == "merge-1" {
		return []string{"other-tree"}, nil
	}
	return []string{"tree-head-" + strings.TrimPrefix(sha, "merge-")}, nil
}

type changingTrees struct {
	*treeStager
	change func()
}

func (s changingTrees) CommitTrees(ctx context.Context, sha string, heads []string) ([]string, error) {
	if len(heads) == 0 {
		s.change()
	}
	return s.treeStager.CommitTrees(ctx, sha, heads)
}

func TestVerifiedReleaseScan(t *testing.T) {
	for _, mode := range []string{"stable", "shared", "changed suffix", "changed during failed read"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2, 3, 4)
			st := changingTrees{&treeStager{mock: m}, func() {
				switch mode {
				case "shared":
					m.addPR(5)
					m.prs[5].Head.Sha = m.prs[1].Head.Sha
				case "changed suffix", "changed during failed read":
					m.prs[4].Head.Sha = "new"
				}
			}}
			if mode == "changed during failed read" {
				st.mode = "unavailable"
			}
			e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", StatusCtx: "queue",
				Policy: Policy{RejectBouncedHeads: true, VerifyMergeTrees: true}}, treeForge{m}, st)
			drive(t, e, 2)
			if st.reads != 2 || (m.nativePending[1] != "") != (mode == "stable") {
				t.Fatalf("tree reads=%d releases=%v", st.reads, m.nativePending)
			}
			if mode == "stable" && m.listCalls != 2 {
				t.Fatalf("got %d scans, want admission and one after Git verification", m.listCalls)
			}
		})
	}
}

func TestDeferredVerifiedRelease(t *testing.T) {
	for _, mode := range []string{"stable", "cancel", "gate", "suffix", "shared"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 3, 4, 5, 6)
			st := changingTrees{&treeStager{mock: m}, func() {
				switch mode {
				case "cancel":
					m.automerge[3], m.scheduleLive[3] = false, false
				case "gate":
					m.runStatus = "failure"
				case "suffix":
					m.prs[6].Head.Sha = "changed"
				case "shared":
					m.addPR(7)
					m.prs[7].Head.Sha = m.prs[3].Head.Sha
				}
			}}
			e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue",
				Policy: Policy{RejectBouncedHeads: true, VerifyMergeTrees: true}}, treeForge{m}, st)
			drive(t, e, 1)
			e.pending = [][]int{{1}}
			if _, err := e.checkActive(t.Context()); err != nil || st.reads != 0 || e.active[0].outcome != "success" {
				t.Fatalf("expected deferred green batch, reads=%d err=%v", st.reads, err)
			}
			e.pending = nil
			if _, err := e.checkActive(t.Context()); err != nil {
				t.Fatal(err)
			}
			if st.reads != 2 || (m.nativePending[3] != "") != (mode == "stable") {
				t.Fatalf("tree reads=%d releases=%v", st.reads, m.nativePending)
			}
		})
	}
}

type waitingScan struct {
	*mock
	fetch   chan struct{}
	revoked chan struct{}
}

func (f waitingScan) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	select {
	case <-f.fetch:
		return f.mock.ListOpenPRs(ctx, owner, repo, base)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f waitingScan) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	err := f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target)
	close(f.revoked)
	return err
}

func TestNativeReadDuringOwnership(t *testing.T) {
	configureBurnInGitEnv(t)
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 2)
	drive(t, e, 2)
	m.addPR(3)
	m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
	if !m.prs[1].Merged || m.latestStatus(3).Status != "success" {
		t.Fatal("expected an inherited approval")
	}

	// The scan waits for the Git read, which cannot finish until revocation.
	f := waitingScan{m, make(chan struct{}), make(chan struct{})}
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			close(f.fetch)
		}
		select {
		case <-f.revoked:
			http.NotFound(w, r)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	e.fc, e.st = f, gitops.NewStager(srv.URL, "", "", "", "")
	e.cfg.Policy.RejectBouncedHeads, e.cfg.Policy.VerifyMergeTrees = true, true
	a := e.active[0]
	a.testedTrees = map[int]string{1: strings.Repeat("b", 40)}
	current := *m.prs[1]
	current.MergeCommitSHA = strings.Repeat("a", 40)
	ok, err := e.confirmMerge(ctx, a.runID, a, current)
	if ctx.Err() != nil {
		t.Fatal("native Git read and approval withdrawal serialized")
	}
	if attempts.Load() != 2 || ok || err == nil || !strings.Contains(e.treeHold, "cannot read the native merge with Git") ||
		m.latestStatus(3).Status != "pending" || len(a.prs) != 2 || m.nativePending[2] != "" {
		t.Fatalf("reads=%d ok=%v err=%v hold=%q statuses=%v", attempts.Load(), ok, err, e.treeHold, m.statuses)
	}
}

func TestGitNativeMergeEvidence(t *testing.T) {
	configureBurnInGitEnv(t)
	dir := initBurnInRepo(t)
	base := gitOutput(t, dir, "rev-parse", "HEAD")
	git(t, dir, "checkout", "-b", "feature")
	git(t, dir, "commit", "--allow-empty", "-m", "change")
	git(t, dir, "checkout", "main")
	git(t, dir, "merge", "--no-ff", "-m", "native", "feature")
	tip := gitOutput(t, dir, "rev-parse", "HEAD")
	tree := gitOutput(t, dir, "rev-parse", "HEAD^{tree}")
	for _, mode := range []string{"match", "wrong parent", "wrong tree", "root", "recovery with conflicting parent"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage"}, m, m)
			drive(t, e, 1)
			e.cfg.Policy.VerifyMergeTrees, e.cfg.Policy.RejectBouncedHeads = true, true
			e.st = gitops.NewStager("file://"+dir, "", "", "", "")
			a := e.active[0]
			a.releasedPR, a.testedTrees = 1, map[int]string{1: tree}
			e.rootAnchor[a.runID] = base
			pr := *m.prs[1]
			pr.Merged, pr.MergeCommitSHA = true, tip
			switch mode {
			case "wrong parent":
				e.rootAnchor[a.runID] = tip
			case "wrong tree":
				a.testedTrees[1] = "different"
			case "root":
				pr.MergeCommitSHA = base
			case "recovery with conflicting parent":
				pr.MergeParentSHA = gitOutput(t, dir, "rev-parse", "HEAD^2")
				m.prs[1] = &pr
				b := &checkpoint.ActiveBatchSnapshot{ReleasedPR: 1, ReleaseTree: tree,
					PRs: []checkpoint.PullRequestSnapshot{{Number: 1, HeadSHA: pr.Head.Sha}}}
				var recovery releaseRecovery
				err := e.recoverTreeRelease(t.Context(), b, pr.MergeParentSHA, &recovery)
				if err == nil || len(recovery.merged) != 0 || !strings.Contains(e.treeHold, "parent") {
					t.Fatalf("conflicting parent credited: merged=%d hold=%q err=%v", len(recovery.merged), e.treeHold, err)
				}
				return
			}
			ok, err := e.confirmMerge(t.Context(), a.runID, a, pr)
			hold := mode == "wrong tree" || mode == "root"
			if ok != (mode == "match") || (err != nil) != hold || (e.treeHold != "") != hold {
				t.Fatalf("confirmed=%v hold=%q err=%v", ok, e.treeHold, err)
			}
		})
	}
}

// Capture the last durable state at the point the forge accepts success.
type releaseForge struct {
	treeForge
	store *memoryCheckpointStore
	at    *checkpoint.QueueSnapshot
}

func (f *releaseForge) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if state == "success" && f.at == nil && f.store.saved != nil {
		snap := f.store.saved.Clone()
		f.at = &snap
	}
	return f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target)
}

func TestTreeReleaseCrash(t *testing.T) {
	for _, mode := range []string{"accepted", "before status", "changed suffix", "held restart", "merge pending"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2, 3)
			store := &memoryCheckpointStore{}
			f := &releaseForge{treeForge: treeForge{m}, store: store}
			st := &treeStager{mock: m}
			cfg := Config{Owner: "org", Repo: "app", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
				Reports: &Reports{TraceAttempts: 8}, Checkpoint: store, Policy: Policy{VerifyMergeTrees: true}}
			e := New(cfg, f, st)
			drive(t, e, 2)
			if f.at == nil || len(f.at.Active) != 1 || f.at.Active[0].ReleasedPR != 0 {
				t.Fatal("expected durable intent without claiming release")
			}
			if mode == "before status" {
				delete(m.prStatuses, m.prs[1].Head.Sha)
				delete(m.nativePending, 1)
				store.saved = f.at
				e = New(cfg, f, st)
				if err := e.loadCheckpoint(t.Context()); err != nil || len(e.active) != 1 || e.active[0].releasedPR != 0 {
					t.Fatalf("intent alone must not prove a release: %v", err)
				}
				return
			}
			if mode == "merge pending" {
				m.prs[2].Head.Sha = "changed"
				store.saved = f.at
				st.mode = "different"
				e = New(cfg, f, st)
				if err := e.Reconcile(t.Context()); err == nil || !strings.Contains(err.Error(), "waiting for native merge of PR #1") {
					t.Fatalf("expected pending merge: %v", err)
				}
				if e.checkpointLoaded || store.saved != f.at {
					t.Fatal("discarded a pending release")
				}
			}
			m.advanceNative()
			if mode == "changed suffix" || mode == "held restart" {
				st.mode = "different"
				if mode == "held restart" {
					drive(t, e, 1)
					if e.treeHold == "" {
						t.Fatal("expected a mismatch before restart")
					}
				}
				m.prs[2].Head.Sha = "changed"
			}
			if mode != "held restart" && mode != "merge pending" {
				store.saved = f.at
			}
			e = New(cfg, f, st)
			for range 6 {
				drive(t, e, 1)
				m.advanceNative()
			}
			if len(m.staged) != 1 {
				t.Fatalf("retested after restart: %v", m.staged)
			}
			if mode == "accepted" {
				if len(e.history.Attempts) != 1 || e.history.Attempts[0].Members[0].ReleasedAt.IsZero() {
					t.Fatal("missing recovered release time")
				}
				if len(m.merged) != 3 || e.treeHold != "" {
					t.Fatalf("merged=%v hold=%s", m.merged, e.treeHold)
				}
			} else if len(m.merged) != 1 || !strings.Contains(e.treeHold, "merge_tree_mismatch: PR #1") {
				t.Fatalf("lost mismatch: merged=%v hold=%s", m.merged, e.treeHold)
			}
		})
	}
}

func TestTreeReleaseRequiresDurableIntent(t *testing.T) {
	m := newMock(-1, 1)
	store := &retryCheckpoint{}
	cfg := Config{Owner: "org", Repo: "app", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Checkpoint: store, Policy: Policy{VerifyMergeTrees: true}}
	e := New(cfg, m, &treeStager{mock: m})
	drive(t, e, 1)
	store.fail = true
	if err := e.Reconcile(t.Context()); err == nil || !strings.Contains(err.Error(), "save queue checkpoint: offline") {
		t.Fatalf("expected failed checkpoint: %v", err)
	}
	m.advanceNative()
	if len(m.merged) != 0 || m.latestStatus(1).Status == "success" {
		t.Fatal("released despite a failed checkpoint")
	}
	store.fail = false
	drive(t, e, 2)
	if len(m.merged) != 1 || len(m.staged) != 1 {
		t.Fatalf("retry merged=%v staged=%v", m.merged, m.staged)
	}
}

func TestDiscardedCheckpointDropsPendingOrigins(t *testing.T) {
	m := newMock(2, 1, 2)
	e := traceEngine(m, 12)
	drive(t, e, 2)
	snap := e.snapshot()
	if len(e.history.Pending) == 0 {
		t.Fatal("missing pending split")
	}
	snap.GatePolicy = "obsolete"
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), snap); err != nil {
		t.Fatal(err)
	}
	if len(restarted.history.Pending) != 0 || len(restarted.history.Attempts) == 0 {
		t.Fatal("discard the pending split but retain its completed parent")
	}
}

func TestVerifyMergeTrees(t *testing.T) {
	for _, mode := range []string{"matching", "different", "unavailable", "base unavailable", "invalid", "native invalid", "missing parent", "wrong base", "restart", "suffix", "off"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2, 3)
			st := &treeStager{mock: m, mode: mode}
			cfg := Config{Owner: "org", Repo: "app", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Metrics: metrics.New(),
				Checkpoint: &memoryCheckpointStore{}, Policy: Policy{VerifyMergeTrees: mode != "off"}}
			e := New(cfg, treeForge{m}, st)
			for i := 0; i < 10; i++ {
				drive(t, e, 1)
				m.advanceNative()
				for _, n := range m.merged {
					m.prs[n].MergeTreeSHA = m.prs[n].MergeCommitSHA
					if mode == "missing parent" {
						m.prs[n].MergeParentSHA = ""
					}
				}
				if mode == "restart" && i == 1 || mode == "suffix" && i == 2 {
					if len(m.merged) != i {
						t.Fatal("unexpected merge count before restart")
					}
					e = New(cfg, treeForge{m}, st)
				}
			}
			if len(m.staged) != 1 {
				t.Fatalf("unexpected retest: %v", m.staged)
			}
			want, reason := 3, ""
			switch mode {
			case "different":
				want, reason = 1, "merge_tree_mismatch"
			case "native invalid", "missing parent":
				want, reason = 1, "merge_tree_unavailable"
			case "unavailable", "base unavailable", "invalid", "wrong base":
				want, reason = 0, "merge_tree_unavailable"
			case "off":
				if st.reads != 0 {
					t.Fatal("tree lookup while disabled")
				}
			}
			status, _ := json.Marshal(cfg.Metrics.StatusSnapshot())
			if len(m.merged) != want || !strings.Contains(string(status), reason) {
				t.Fatalf("merged=%v status=%s", m.merged, status)
			}
			if reason != "" && (len(e.active) != 1 || e.active[0].outcome != "success" || len(m.bounced) != 0) {
				t.Fatal("lost green result")
			}
			if mode == "different" {
				for _, value := range []string{"#1", "tree-head-1", "other-tree"} {
					if !strings.Contains(string(status), value) {
						t.Fatalf("missing %q in %s", value, status)
					}
				}
			}
		})
	}
}

func TestReleaseReadsQueueStatusOnce(t *testing.T) {
	for _, policy := range []Policy{{}, {ExternalMerger: true}, {RejectBouncedHeads: true}} {
		m := newMock(-1, 1)
		e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: policy}, m, m)
		drive(t, e, 1)
		m.statusReads = 0
		drive(t, e, 1)
		if m.statusReads != 1 || len(m.merged) != 1 {
			t.Errorf("policy %+v: reads=%d merged=%v", policy, m.statusReads, m.merged)
		}
	}
}

func TestManualMergeWithAnotherStageSuccess(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage"}, m, m)
	drive(t, e, 1)
	a := e.active[0]
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: e.commitURL("other"), CreatedAt: e.now()}}
	pr := *m.prs[1]
	pr.Merged, pr.MergeCommitSHA, pr.MergeParentSHA = true, "manual", e.rootAnchor[a.runID]
	ok, err := e.confirmMerge(t.Context(), a.runID, a, pr)
	if err != nil || ok || len(e.pending) != 1 || e.pending[0][0] != 2 {
		t.Fatalf("unexpected merge should restage the suffix: ok=%v pending=%v err=%v", ok, e.pending, err)
	}
}

func TestRejectionRetryPreservesNewDecision(t *testing.T) {
	m := newMock(1, 1)
	cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{ExternalMerger: true}}
	e := New(cfg, m, m)
	m.failStatusState, m.failStatusCount = "failure", 1
	drive(t, e, 2)
	if len(e.pendingRejections) != 1 {
		t.Fatal("missing rejection retry")
	}
	snapshot := e.snapshot()
	e = New(cfg, m, m)
	if err := e.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	m.prs[1].Head.Sha = "replacement"
	m.addPR(2)
	m.prs[2].Base.Ref, m.prs[2].Head.Sha = "other", "head-1"
	m.prStatuses[m.prs[2].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: e.commitURL("other")}}
	e.retryRejections(t.Context())
	if m.latestStatus(2).Status != "success" || len(e.pendingRejections) != 0 {
		t.Fatalf("obsolete rejection: %v, pending=%v", m.prStatuses, e.pendingRejections)
	}
}

func TestRejectionNeedsUniqueHead(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.prs[2].Base.Ref, m.prs[2].Head.Sha = "other", "head-1"
	e := New(Config{Base: "main", StatusCtx: "queue", Policy: Policy{ExternalMerger: true}}, m, m)
	if e.bounce(t.Context(), "run", 1, "head-1", "conflict", "failure", "") || len(m.statuses) != 0 {
		t.Fatal("rejected a shared head")
	}
	e.pendingRejections = map[string]string{"head-1": "failure"}
	e.retryRejections(t.Context())
	if len(m.statuses)+len(e.pendingRejections) != 0 {
		t.Fatal("replayed a rejection against a shared head")
	}
}

func TestRetryKeepsExistingDecision(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", Policy: Policy{RejectBouncedHeads: true}}, m, m)
	e.pendingRejections = map[string]string{"head-1": "error"}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "success", TargetURL: e.commitURL("other")}}
	e.retryRejections(t.Context())
	if len(m.statuses)+len(e.pendingRejections) != 0 {
		t.Fatal("replayed a rejection over a newer decision")
	}
}

func TestRetryAfterQueueAnnotation(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", Policy: Policy{RejectBouncedHeads: true}}, m, m)
	e.pendingRejections = map[string]string{"head-1": "failure"}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "pending", Description: queueBlockedDescription}}
	e.retryRejections(t.Context())
	if !isRejection(m.latestStatus(1)) {
		t.Fatal("prior queue annotation suppressed the rejection")
	}
}

func TestRetryRejectedHead(t *testing.T) {
	m := newMock(1, 1)
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{ExternalMerger: true}}
	e := New(cfg, m, m)
	m.failStatusState, m.failStatusCount = "failure", 2
	drive(t, e, 2)
	snapshot := e.snapshot()
	e = New(cfg, m, m)
	if err := e.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	m.addPR(2)
	drive(t, e, 1)
	if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 {
		t.Fatalf("only the unrelated PR should enter staging: %v", m.staged)
	}
	drive(t, e, 4)
	if m.latestStatus(1).Description != rejectedHead || !m.scheduleLive[1] || len(m.staged) != 2 {
		t.Fatalf("rejection did not survive restart: %v, %v", m.prStatuses, m.staged)
	}
	m.prs[1].Head.Sha = "replacement"
	delete(m.prStatuses, m.prs[1].Head.Sha)
	drive(t, e, 1)
	if len(m.staged) != 3 || m.staged[2][0] != 1 {
		t.Fatalf("replacement head not admitted: %v", m.staged)
	}
}

func TestRejectionAlreadyDelivered(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", Policy: Policy{RejectBouncedHeads: true}}, m, m)
	e.pendingRejections = map[string]string{"head-1": "error"}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "error", Description: rejectedHead}}
	drive(t, e, 1)
	if len(m.staged)+len(m.statuses)+len(e.pendingRejections) != 0 {
		t.Fatal("replayed a delivered rejection or staged its head")
	}
}

func TestWithdrawnExternalSchedule(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{ExternalMerger: true}}, m, m)
	drive(t, e, 1)
	m.automerge[1], m.scheduleLive[1] = false, false
	drive(t, e, 1)
	if m.bounced[1] || isRejection(m.latestStatus(1)) || m.scheduleLive[1] {
		t.Fatalf("withdrawn PR treated as a rejection: %v", m.prStatuses)
	}
	m.automerge[1], m.scheduleLive[1] = true, true
	drive(t, e, 1)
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
	drive(t, e, 1)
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
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "failure", Description: "merge queue: PR rejected"}}
	e := New(cfg, m, m)
	drive(t, e, 1)
	if len(m.staged) != 0 {
		t.Fatal("restaged the rejected head")
	}
	m.prs[1].Head.Sha = "replacement"
	delete(m.prStatuses, m.prs[1].Head.Sha) // No rejection on the replacement commit.
	drive(t, e, 1)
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
			m.prStatuses[m.prs[1].Head.Sha] = nil
		} else {
			m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "external/test", Status: state}}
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
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "external/test"}}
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

func TestVerifiedLeafKeepsStagingRef(t *testing.T) {
	m := newMock(2, 1, 2)
	e := traceEngine(m, 8)
	e.cfg.Policy.VerifyMergeTrees = true
	drive(t, e, 4)
	if len(m.stagingBranches) < 2 || strings.Contains(strings.Join(m.calls, ","), "delete:"+m.stagingBranches[1]) {
		t.Fatalf("staging branch must remain fetchable until landing: %v", m.calls)
	}
}
