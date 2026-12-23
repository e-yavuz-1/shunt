package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
)

func holdEngine(t *testing.T, threshold int, m *mock) (*Engine, *hold.Store, hold.Queue) {
	t.Helper()
	s, err := hold.Open(filepath.Join(t.TempDir(), "holds.db"), threshold)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	q := hold.Queue{Owner: "o", Repo: "r", Base: "main"}
	cfg := Config{Owner: q.Owner, Repo: q.Repo, Base: q.Base, StatusCtx: "queue", StagingBranch: "stage", Holds: s}
	return New(cfg, m, m), s, q
}

func TestCleanupDeliveryResult(t *testing.T) {
	for _, want := range []string{"sent", "unconfirmed"} {
		t.Run(want, func(t *testing.T) {
			e, s, q := holdEngine(t, 0, newMock(-1, 1))
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "GET /api/v1/repos/o/r/actions/runs":
					fmt.Fprint(w, `{"workflow_runs":[{"id":42,"workflow_id":"test","commit_sha":"tip","prettyref":"stage-1","trigger_user":{"login":"bot"},"trigger_event":"push","event":"push","status":"running"}]}`)
				case "GET /api/v1/repos/o/r/actions/runs/42/jobs":
					fmt.Fprint(w, `[{"run_id":42,"attempt":1}]`)
				case "POST /api/v1/repos/o/r/actions/runs/42/cancel":
					posts.Add(1)
					if want == "unconfirmed" {
						w.WriteHeader(http.StatusBadRequest)
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			e.fc = forge.New(srv.URL, "bot")
			e.cfg.BotUser, e.cfg.StaleWorkflows = "bot", "test"
			a := &activeBatch{stagingBranch: "stage-1", stagingSHA: "tip"}
			if err := e.cancelUnused(t.Context(), a); (err == nil) != (want == "sent") {
				t.Fatalf("cleanup: %v", err)
			}
			if err := e.cancelUnused(t.Context(), a); err == nil || posts.Load() != 1 {
				t.Fatalf("repeated cleanup: %v, posts %d", err, posts.Load())
			}
			state, err := s.Read(q)
			if err != nil || len(state.Pending) != 1 || state.Pending[0].Result != want || state.Pending[0].Sequence != 1 {
				t.Fatalf("pending: %+v %v", state.Pending, err)
			}
		})
	}
}

func TestHoldActiveHead(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		sha := strings.Repeat("a", 40)
		m.prs[1].Head.Sha = sha
		e, s, q := holdEngine(t, 0, m)
		m.runStatus = "running"
		drive(e, 1)
		c := hold.Command{ID: "hold", Action: "hold", Scope: "sha", PR: 1, SHA: sha, Reason: "investigate", Cancel: cancel}
		if _, err := s.Apply(q, "alice", c); err != nil {
			t.Fatal(err)
		}
		drive(e, 1)
		if !cancel && (len(e.active) != 1 || len(m.staged) != 1) {
			t.Fatal("interrupted an active run by default")
		}
		m.runStatus = "cancelled"
		if !cancel {
			drive(e, 1)
		}
		m.runStatus = "success"
		drive(e, 5)
		if fmt.Sprint(m.merged) != "[2]" || len(m.bounced) != 0 || fmt.Sprint(m.staged) != "[[1 2] [2]]" {
			t.Fatalf("cancel=%v merged=%v staged=%v", cancel, m.merged, m.staged)
		}
		m.prs[1].Head.Sha = strings.Repeat("b", 40)
		drive(e, 3)
		if fmt.Sprint(m.merged) != "[2 1]" {
			t.Fatalf("new head stayed blocked: %v", m.merged)
		}
	}
}

func TestRunNowWindow(t *testing.T) {
	for _, mode := range []string{"ready", "revoked", "restart", "held", "empty"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			s.Allowed = func(_ context.Context, queue hold.Queue, actor string) bool {
				return mode != "revoked" && actor == "alice" && queue == q
			}
			drive(e, 1)
			c := hold.Command{ID: "one", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
			if _, err := s.Apply(q, "alice", c); err != nil {
				t.Fatal(err)
			}
			m.prs[1].Head.Sha = "new"
			m.addPR(3)
			want := "[]"
			switch mode {
			case "ready":
				want = "[[2]]"
			case "restart":
				e = New(e.cfg, m, m)
				s.SetWindow(q, nil)
			case "held":
				if _, err := s.Apply(q, "alice", hold.Command{ID: "pause", Scope: "pr", PR: 2, Action: "hold", Reason: "review"}); err != nil {
					t.Fatal(err)
				}
			case "empty":
				m.prs = map[int]*forge.PullRequest{}
			}
			drive(e, 1)
			if _, err := s.Apply(q, "alice", c); err != nil {
				t.Fatal(err)
			}
			m.addPR(4)
			drive(e, 1)
			if fmt.Sprint(m.staged) != want {
				t.Fatalf("staged %v, want %s", m.staged, want)
			}
			state, err := s.Read(q)
			if err != nil || len(state.Pending) != 0 {
				t.Fatalf("request carried over: %v %v", state, err)
			}
		})
	}
}

type interruptedStage struct {
	*mock
	stop context.CancelFunc
}

func (s interruptedStage) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (string, int, error) {
	sha, conflict, err := s.mock.BuildStaging(ctx, base, branch, refs)
	s.stop()
	return sha, conflict, err
}

func TestDrainRestartAfterPush(t *testing.T) {
	for _, checkpoint := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint=%t", checkpoint), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "holds.db")
			open := func() *hold.Store {
				store, err := hold.Open(path, 0)
				if err != nil {
					t.Fatal(err)
				}
				return store
			}
			m := newMock(-1, 1, 2)
			cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Holds: open()}
			if checkpoint {
				cfg.Checkpoint = &memoryCheckpointStore{}
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			e := New(cfg, m, interruptedStage{m, stop})
			if err := e.Reconcile(ctx); err != context.Canceled || fmt.Sprint(m.staged) != "[[1 2]]" {
				t.Fatalf("expected interruption after push: %v %v", err, m.staged)
			}
			if _, err := cfg.Holds.Apply(e.holdQueue(), "operator", hold.Command{ID: "stop", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
				t.Fatal(err)
			}
			if err := cfg.Holds.Close(); err != nil {
				t.Fatal(err)
			}
			cfg.Holds = open()
			defer cfg.Holds.Close()
			m.prs[2].Head.Sha = "replacement"
			m.addPR(3)
			next := New(cfg, m, m)
			drive(next, 5)
			if fmt.Sprint(m.staged) != "[[1 2] [1]]" || fmt.Sprint(m.merged) != "[1]" {
				t.Fatalf("expected only the unchanged admitted PR: staged=%v merged=%v", m.staged, m.merged)
			}
		})
	}
}

func TestDrainKeepsAdmittedWork(t *testing.T) {
	m := newMock(2, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	drive(e, 1)
	m.addPR(3)
	apply := func(id, action, target string) error {
		_, err := s.Apply(q, "alice", hold.Command{ID: id, Action: action, Scope: "queue", Reason: "maintenance", IfHold: target})
		return err
	}
	if err := apply("stop", "drain", ""); err != nil {
		t.Fatal(err)
	}
	drive(e, 12)
	if fmt.Sprint(m.merged) != "[1]" || !m.bounced[2] {
		t.Fatalf("drain: merged %v bounced %v", m.merged, m.bounced)
	}
	if apply("bad", "resume", "alice/other") != hold.ErrConflict {
		t.Fatal("resumed a different drain")
	}
	if apply("pause", "hold", "") != nil || apply("start", "resume", "alice/stop") != nil {
		t.Fatal("hold and drain could not coexist")
	}
	drive(e, 2)
	if len(m.merged) != 1 {
		t.Fatal("resume cleared a queue hold")
	}
	if err := apply("release", "unhold", "alice/pause"); err != nil {
		t.Fatal(err)
	}
	drive(e, 5)
	if fmt.Sprint(m.merged) != "[1 3]" {
		t.Fatalf("resume: %v", m.merged)
	}
}

func TestPendingSelectionSurvivesRestart(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	e.enqueue([]int{1})
	e.readyHeads = map[int]string{1: m.prs[1].Head.Sha}
	e.cfg.Lease = nil
	next := New(e.cfg, m, m)
	next.cfg.BatchLinger = time.Hour
	next.applySnapshot(e.snapshot())
	m.prs[1].Head.Sha = "changed"
	drive(next, 1)
	if len(m.staged) != 0 {
		t.Fatal("new head inherited an earlier selection")
	}
}

func TestDrainExcludesReplacementHead(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 1)
	if _, err := s.Apply(q, "alice", hold.Command{ID: "stop", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	m.prs[1].Head.Sha = "changed"
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 1 || rows[0].Code != "draining" || rows[0].Eligible || rows[0].Position != 0 {
		t.Fatal(rows, err)
	}
	drive(e, 3)
	if len(m.staged) != 1 {
		t.Fatalf("replacement admitted during drain: %v", m.staged)
	}
}

func TestRunNowFailure(t *testing.T) {
	for _, mode := range []string{"batch", "single", "restart", "checkpoint", "error", "bisect"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(1, 1)
			if mode != "single" {
				m.addPR(2)
			}
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			s.BisectRunNow = mode == "bisect"
			if mode == "checkpoint" {
				e.cfg.Checkpoint = &memoryCheckpointStore{}
			}
			s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
			drive(e, 1)
			c := hold.Command{ID: "start", Action: "run_now", Scope: "queue", Reason: "test", Window: s.Window(q).ID}
			if _, err := s.Apply(q, "alice", c); err != nil {
				t.Fatal(err)
			}
			drive(e, 1)
			if len(m.staged) != 1 {
				t.Fatal("manual batch did not start")
			}
			if mode == "restart" || mode == "checkpoint" {
				e = New(e.cfg, m, m)
				drive(e, 1)
			}
			if mode == "error" {
				m.runStatus = "error"
			}
			builds := len(m.staged)
			e.cfg.BatchLinger = 0
			drive(e, 4)
			state, err := s.Read(q)
			if mode == "bisect" {
				if err != nil || len(state.Holds) != 0 || len(m.staged) <= builds || !m.bounced[1] {
					t.Fatalf("expected isolation: %v %v %v", m.staged, state.Holds, err)
				}
				return
			}
			if err != nil || len(state.Holds) != 1 || len(m.staged) != builds || len(m.bounced) != 0 || len(e.pending)+len(e.active) != 0 {
				t.Fatalf("manual failure continued: staged=%v holds=%v err=%v", m.staged, state.Holds, err)
			}
			h := state.Holds[0]
			if h.Scope != "batch" || len(h.Members) != len(m.prs) || !state.Match(1, "head-1").Held || state.Match(1, "changed").Held {
				t.Fatal(h)
			}
			m.runStatus = ""
			m.addPR(3)
			drive(e, 4)
			if !m.prs[3].Merged {
				t.Fatal("unrelated work blocked")
			}
			if _, err := s.Apply(q, "alice", hold.Command{ID: "retry", Action: "unhold", Scope: "batch", Batch: h.Batch, IfHold: h.Actor + "/" + h.ID, Reason: "isolate"}); err != nil {
				t.Fatal(err)
			}
			drive(e, 8)
			if !m.bounced[1] {
				t.Fatal("normal queue inherited manual failure policy")
			}
		})
	}
}

func TestDrainCommentsDoNotSchedule(t *testing.T) {
	m := newMock(-1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.QueueComments = true
	if _, err := s.Apply(q, "alice", hold.Command{ID: "stop", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	m.addPR(1)
	drive(e, 2)
	rows, err := e.queueCommentStatuses(t.Context())
	if err != nil || len(rows) != 0 || strings.Contains(fmt.Sprint(m.calls), "schedule:1") {
		t.Fatal(m.calls, rows, err)
	}
}

func TestLegacyPendingDuringDrain(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	snap := e.snapshot()
	snap.Pending = [][]int{{1, 2}}
	snap.PendingHeads = map[int]string{2: "head-2"}
	e.cfg.Checkpoint = &memoryCheckpointStore{saved: &snap}
	m.prs[1].Head.Sha = "replacement"
	if _, err := s.Apply(q, "alice", hold.Command{ID: "pause", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	drive(e, 1)
	if fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatal(m.staged)
	}
}

func TestDrainCommentsDoNotSchedule(t *testing.T) {
	m := newMock(-1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.QueueComments = true
	if _, err := s.Apply(q, "alice", hold.Command{ID: "stop", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	m.addPR(1)
	drive(e, 2)
	rows, err := e.queueCommentStatuses(t.Context())
	if err != nil || len(rows) != 0 || strings.Contains(fmt.Sprint(m.calls), "schedule:1") {
		t.Fatal(m.calls, rows, err)
	}
}

func TestLegacyPendingDuringDrain(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	snap := e.snapshot()
	snap.Pending = [][]int{{1, 2}}
	snap.PendingHeads = map[int]string{2: "head-2"}
	e.cfg.Checkpoint = &memoryCheckpointStore{saved: &snap}
	m.prs[1].Head.Sha = "replacement"
	if _, err := s.Apply(q, "alice", hold.Command{ID: "pause", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	drive(e, 1)
	if fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatal(m.staged)
	}
}
