package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestRestartWithoutReleaseEvidence(t *testing.T) {
	m := newMock(-1, 1)
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"queue"}}
	var logs bytes.Buffer
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	start := func() *Engine {
		e := New(cfg, treeForge{m}, m)
		e.cfg.Policy.builtInForge = true
		return e
	}
	drive(t, start(), 2)
	grant := m.latestStatus(1)
	if !isLandingSuccess(grant) || m.nativePending[1] == "" {
		t.Fatal("expected pending release")
	}
	m.branchHead = "advanced"
	m.addPR(2)
	e := start()
	drive(t, e, 1)
	if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 || m.latestStatus(1) != grant ||
		!strings.Contains(logs.String(), "unverified_release") {
		t.Fatalf("unexpected admission: %v, %s", m.staged, logs.String())
	}
	e.cfg.Reports = &Reports{}
	e.publishReport()
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 2 || rows[1].Reason != unverifiedRelease || rows[1].Eligible || !strings.Contains(rows[1].Next, "new commit") {
		t.Errorf("missing safe recovery instructions: %v, %v", rows, err)
	}
	// The staged PR can switch to the outstanding head before requeue.
	m.prs[1].State = "closed"
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	prs, err := e.resolve(t.Context(), []int{2})
	if err != nil || len(prs) != 0 || m.latestStatus(2) != grant {
		t.Fatalf("unexpected requeue: %v, status=%v, err=%v", prs, m.latestStatus(2), err)
	}
	m.prs[2].Head.Sha = "fresh"
	if prs, err := e.resolve(t.Context(), []int{2}); err != nil || len(prs) != 1 {
		t.Fatalf("fresh head blocked: %v, %v", prs, err)
	}
}

func TestRebaseTipDoesNotProveDirectParent(t *testing.T) {
	e, m := readyPrefix()
	var logs bytes.Buffer
	e.logger = slog.New(slog.NewTextHandler(&logs, nil))
	m.beforeNative = func(int) { m.branchHead = "first-rebased-commit" }
	if _, err := e.finalizeReadyTree(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.merged) != 1 || !strings.Contains(logs.String(), "verification=unverified") {
		t.Fatalf("expected explicit unverified outcome: merged=%v logs=%s", m.merged, logs.String())
	}
	for _, tr := range e.Transitions() {
		if tr.Kind == "landed" {
			t.Fatal("credited an unverified rebase")
		}
	}
}

type mergeParentForge struct {
	*mock
	client *forge.Client
}

func (f mergeParentForge) GetPR(ctx context.Context, owner, repo string, n int) (forge.PullRequest, error) {
	if n == 1 {
		return f.client.GetPR(ctx, owner, repo, n)
	}
	return f.mock.GetPR(ctx, owner, repo, n)
}

func TestMergeParentReadFailure(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   string
	}{
		{http.StatusForbidden, "denied", "http 403"},
		{http.StatusNotFound, "missing", "merge_check_failed"},
		{http.StatusOK, `{"sha":"merge-1","parents":[{"sha":"anchor-main"},{"sha":false}]}`, "*json.UnmarshalTypeError"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue"}, m, m)
			drive(t, e, 2)
			if !m.prs[1].Merged || len(e.active) != 1 || e.active[0].releasedPR != 1 {
				t.Fatal("expected a released prefix")
			}
			a := e.active[0]
			deadline := a.releasedAt.Add(nativeMergeTimeout)
			m.addPR(3)
			m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/repos/o/r/pulls/1":
					json.NewEncoder(w).Encode(m.prs[1])
				case "/api/v1/repos/o/r/git/commits/merge-1":
					w.WriteHeader(tc.status)
					fmt.Fprint(w, tc.body)
				default:
					t.Errorf("unexpected request: %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			var logs bytes.Buffer
			e.logger = slog.New(slog.NewTextHandler(&logs, nil))
			e.fc = mergeParentForge{m, forge.New(srv.URL, "")}
			e.cfg.Policy.builtInForge = true
			drive(t, e, 1)
			if len(e.active) != 1 || e.active[0] != a || m.latestStatus(3).Status != "pending" || !strings.Contains(logs.String(), tc.want) {
				t.Fatalf("lost release or missed withdrawal: %v, %s", m.statuses, logs.String())
			}
			e.now = func() time.Time { return deadline }
			drive(t, e, 1)
			if len(e.active) != 0 || len(m.nativePending) != 0 || len(e.pending) != 1 || len(e.pending[0]) != 1 || e.pending[0][0] != 2 {
				t.Fatalf("expected only the suffix requeued at timeout: %v, %v", e.pending, m.statuses)
			}
		})
	}
}

func TestMergeParentVisibleAfterRestart(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 4)
	drive(t, e, 2)
	parent := m.prs[1].MergeParentSHA
	m.prs[1].MergeParentSHA = ""
	e = New(e.cfg, m, m)
	drive(t, e, 1)
	if len(e.active) != 1 || e.active[0].releasedPR != 1 || len(m.merged) != 1 {
		t.Fatalf("lost unverified prefix: active=%d merged=%v", len(e.active), m.merged)
	}
	m.prs[1].MergeParentSHA = parent
	drive(t, e, 2)
	if len(m.staged) != 1 || len(m.merged) != 2 || m.merged[1] != 2 {
		t.Fatalf("release after parent lookup: staged=%v merged=%v", m.staged, m.merged)
	}
}

func TestMergeParentMissingOnStaleRestore(t *testing.T) {
	for _, mode := range []string{"released", "status only", "verify trees", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			cfg := traceEngine(m, 4).cfg
			cfg.Policy.RejectBouncedHeads = true
			cfg.Policy.VerifyMergeTrees = mode == "verify trees"
			store := cfg.Checkpoint.(*memoryCheckpointStore)
			f := &releaseForge{treeForge: treeForge{m}, store: store}
			st := &treeStager{mock: m}
			drive(t, New(cfg, f, st), 2)
			if f.at == nil || f.at.Active[0].ReleasedPR != 0 || store.saved.Active[0].ReleasedPR != 1 {
				t.Fatal("missing release checkpoints")
			}
			if mode == "status only" {
				store.saved = f.at
			}
			m.advanceNative()
			m.prs[1].MergeParentSHA = ""
			m.prs[2].Head.Sha = "changed"
			m.addPR(3)
			m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
			want := "pending"
			if mode == "foreign" {
				m.prStatuses[m.prs[1].Head.Sha][0].TargetURL += "/other"
				want = "success"
			}
			e := New(cfg, f, st)
			if err := e.loadCheckpoint(t.Context()); err != nil || len(e.active) != 0 || m.latestStatus(3).Status != want ||
				(e.treeHold != "") != cfg.Policy.VerifyMergeTrees {
				t.Fatalf("stale release: %v, status=%v, hold=%q", err, m.latestStatus(3), e.treeHold)
			}
			for _, tr := range e.Transitions() {
				if tr.Kind == "landed" {
					t.Fatal("credited a merge without parent evidence")
				}
			}
		})
	}
}

func TestRestoreSharedReleaseAfterReadFailure(t *testing.T) {
	m := newMock(-1, 1, 2)
	cfg := traceEngine(m, 4).cfg
	cfg.Policy.RejectBouncedHeads, cfg.Policy.VerifyMergeTrees = true, true
	store := &retryCheckpoint{}
	cfg.Checkpoint = store
	f := &releaseForge{treeForge: treeForge{m}, store: &store.memoryCheckpointStore}
	st := &treeStager{mock: m}
	drive(t, New(cfg, f, st), 2)
	if f.at == nil || f.at.Active[0].ReleasedPR != 0 || m.nativePending[1] == "" {
		t.Fatal("expected a written approval with only the intent saved")
	}
	store.saved = f.at
	m.advanceNative()
	m.addPR(3)
	m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
	store.fail = true
	if err := New(cfg, f, st).loadCheckpoint(t.Context()); err == nil || m.latestStatus(3).Status != "success" {
		t.Fatalf("changed approval without saving delivery: %v, writes=%v", err, m.statuses)
	}
	store.fail = false
	m.getPRErrors[2] = 1
	if err := New(cfg, f, st).loadCheckpoint(t.Context()); err == nil || m.getPRErrors[2] != 0 {
		t.Fatalf("expected interrupted suffix read, got %v", err)
	}
	e := New(cfg, f, st)
	if err := e.loadCheckpoint(t.Context()); err != nil || e.treeHold != "" || m.latestStatus(3).Status != "pending" {
		t.Fatalf("lost delivery after retry: %v, hold=%q, writes=%v", err, e.treeHold, m.statuses)
	}
	drive(t, e, 1)
	if m.nativePending[2] == "" || len(m.staged) != 1 {
		t.Fatalf("failed to resume the verified suffix: %v %v", m.nativePending, m.staged)
	}
}
