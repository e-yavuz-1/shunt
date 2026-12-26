package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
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
	cfg := Config{Owner: q.Owner, Repo: q.Repo, Base: q.Base, StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{Holds: s}}
	return New(cfg, m, m), s, q
}

func TestHoldActiveHead(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		sha := strings.Repeat("a", 40)
		m.prs[1].Head.Sha = sha
		e, s, q := holdEngine(t, 0, m)
		m.runStatus = "running"
		drive(t, e, 1)
		c := hold.Command{ID: "hold", Action: "hold", Scope: "sha", PR: 1, SHA: sha, Reason: "investigate", Cancel: cancel}
		if _, err := s.Apply(q, "alice", c); err != nil {
			t.Fatal(err)
		}
		drive(t, e, 1)
		if !cancel && (len(e.active) != 1 || len(m.staged) != 1) {
			t.Fatal("interrupted an active run by default")
		}
		m.runStatus = "cancelled"
		if !cancel {
			drive(t, e, 1)
		}
		m.runStatus = "success"
		drive(t, e, 5)
		if fmt.Sprint(m.merged) != "[2]" || len(m.bounced) != 0 || len(e.trees) != 0 || fmt.Sprint(m.staged) != "[[1 2] [2]]" {
			t.Fatalf("cancel=%v merged=%v staged=%v", cancel, m.merged, m.staged)
		}
		m.prs[1].Head.Sha = strings.Repeat("b", 40)
		drive(t, e, 3)
		if fmt.Sprint(m.merged) != "[2 1]" {
			t.Fatalf("new head stayed blocked: %v", m.merged)
		}
	}
}

func TestHoldDuringAdmission(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	m.beforeAutomergeState = func(int) {
		m.beforeAutomergeState = nil
		if _, err := s.Apply(q, "operator", hold.Command{ID: "one", Action: "hold", Scope: "pr", PR: 1, Reason: "check"}); err != nil {
			t.Fatal(err)
		}
	}
	drive(t, e, 2)
	if fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatalf("staged a newly held PR: %v", m.staged)
	}
}

func TestHoldDuringGateRead(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	drive(t, e, 1)
	first := e.active[0]
	m.addPR(3)
	other := &activeBatch{runID: "independent", stagingBranch: "stage-independent-1-r", stagingSHA: "other", prs: []forge.PullRequest{*m.prs[3]}}
	e.active = append(e.active, other)
	m.runStatus = "failure"
	m.beforeRunStatus = func(sha string) {
		if sha == first.stagingSHA {
			m.beforeRunStatus = nil
			_, err := s.Apply(q, "operator", hold.Command{ID: "one", Action: "hold", Scope: "pr", PR: 1, Reason: "investigate"})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(e.trees) != 0 || len(e.active) != 1 || e.active[0] != other || fmt.Sprint(e.pending) != "[[2]]" {
		t.Fatalf("unexpected split or retirement: active=%d trees=%d pending=%v", len(e.active), len(e.trees), e.pending)
	}
}

func TestQueuePauseAndQuarantine(t *testing.T) {
	m := newMock(1, 1)
	m.prs[1].Head.Sha = strings.Repeat("a", 40)
	e, s, q := holdEngine(t, 1, m)
	c := hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "pause"}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 3)
	if len(m.staged) != 0 {
		t.Fatal("started a paused queue")
	}
	c.Action, c.ID = "unhold", "resume"
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 5)
	state, err := s.Read(q)
	if err != nil || !state.Match(1, m.prs[1].Head.Sha).Held || len(m.staged) != 1 || m.bounced[1] {
		t.Fatalf("quarantine: %+v attempts=%v err=%v", state, m.staged, err)
	}
}

type holdingForge struct {
	*mock
	onBaseRead func()
}

func (f holdingForge) BranchHead(ctx context.Context, owner, repo, branch string) (string, error) {
	f.onBaseRead()
	return f.mock.BranchHead(ctx, owner, repo, branch)
}

func TestHoldDuringFinalBaseRead(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	drive(t, e, 1)
	a := e.active[0]
	e.fc = holdingForge{m, func() {
		_, err := s.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review"})
		if err != nil {
			t.Fatal(err)
		}
	}}
	_, _, err := e.land(t.Context(), a.runID, a, releaseChecks{freshGate: true})
	if err != nil || a.releasedPR != 0 || len(m.merged) != 0 {
		t.Fatalf("release after hold: released=%d merged=%v err=%v", a.releasedPR, m.merged, err)
	}
}

func TestUnavailableHoldHead(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e, s, q := holdEngine(t, 0, m)
	until := time.Now().Add(time.Hour)
	e.now = func() time.Time { return until }
	for _, n := range []int{1, 2} {
		m.prs[n].Head.Sha = fmt.Sprintf("%040x", n)
		c := hold.Command{ID: fmt.Sprint(n), Action: "hold", Scope: "pr", PR: n, SHA: m.prs[n].Head.Sha, OnPush: true, Reason: "review"}
		if n == 2 {
			c.Until = until
		}
		if _, err := s.Apply(q, "operator", c); err != nil {
			t.Fatal(err)
		}
	}
	m.getPRErrors[1] = 10
	if err := e.Reconcile(t.Context()); err != nil {
		t.Errorf("unavailable head blocked queue: %v", err)
	}
	state, err := s.Read(q)
	if err != nil || !state.Match(1, "").Held || state.Match(2, "").Held || fmt.Sprint(m.staged) != "[[2 3]]" {
		t.Fatalf("expired hold or unrelated work blocked: holds=%v staged=%v err=%v", state.Holds, m.staged, err)
	}
	m.getPRErrors[1] = 0
	m.prs[1].Head.Sha = strings.Repeat("b", 40)
	if err := e.refreshHolds(t.Context()); err != nil || e.holds.Match(1, "").Held {
		t.Fatalf("hold did not recover on push: %v", err)
	}
}

// An aggregate gate can remain unreadable or stale after the runner stops.
type stoppedStage struct{ *mock }

func (stoppedStage) StageBusy(context.Context, string, string, string, string) (bool, error) {
	return false, nil
}

func TestHeldGateDeadline(t *testing.T) {
	for _, tc := range []struct {
		name, status string
		timeout      time.Duration
	}{
		{"running", "running", time.Minute},
		{"unreadable", "", time.Minute},
		{"missing", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e, s, q := holdEngine(t, 0, m)
			e.cfg.GateTimeout = tc.timeout
			now := time.Now()
			e.now = func() time.Time { return now }
			drive(t, e, 1)
			c := hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review"}
			if _, err := s.Apply(q, "operator", c); err != nil {
				t.Fatal(err)
			}
			m.runStatus, m.runStatusSet = tc.status, true
			if tc.name == "unreadable" {
				m.runStatusErr = fmt.Errorf("gate unavailable")
			}
			deadline := tc.timeout
			if deadline == 0 {
				deadline = missingGateGrace(0)
			}
			now = now.Add(deadline - time.Second)
			drive(t, e, 1)
			if len(e.active) != 1 || len(m.staged) != 1 {
				t.Fatal("retired the held attempt too early")
			}
			now = now.Add(time.Second)
			e.fc = stoppedStage{m}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatalf("held timeout: %v", err)
			}
			if len(e.active) != 1 || fmt.Sprint(m.staged) != "[[1 2] [2]]" {
				t.Fatalf("held timeout: staged=%v", m.staged)
			}
			e.fc = m
			m.runStatusErr, m.runStatus = nil, "success"
			drive(t, e, 4)
			if fmt.Sprint(m.staged) != "[[1 2] [2]]" || fmt.Sprint(m.merged) != "[2]" || len(m.bounced) != 0 || len(e.trees) != 0 {
				t.Fatalf("held timeout: staged=%v merged=%v bounced=%v", m.staged, m.merged, m.bounced)
			}
		})
	}
}

func TestNewHeadSupersedesHeldAttempt(t *testing.T) {
	m := newMock(-1, 1)
	m.prs[1].Head.Sha = strings.Repeat("a", 40)
	e, s, q := holdEngine(t, 0, m)
	drive(t, e, 1)
	c := hold.Command{ID: "pause", Action: "hold", Scope: "sha", PR: 1, SHA: m.prs[1].Head.Sha, Reason: "review"}
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	m.runStatus = "running"
	drive(t, e, 1)
	m.prs[1].Head.Sha = strings.Repeat("b", 40)
	drive(t, e, 2)
	if len(m.staged) != 2 || len(e.active) != 1 || e.active[0].prs[0].Head.Sha != m.prs[1].Head.Sha {
		t.Fatalf("new head did not recover: staged=%v", m.staged)
	}
}

func TestWithdrawRetiredAttempt(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	drive(t, e, 1)
	a := e.active[0]
	before, _ := s.Batches(q)
	e.cleanupBatch(t.Context(), a)
	after, ok := s.Batches(q)
	if !ok || before[a.stagingBranch].SHA == "" || after[a.stagingBranch].SHA != "" {
		t.Fatalf("retired attempt still selectable: before=%v after=%v", before, after)
	}
}

func TestQueueHoldTracksReleasedMerge(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	drive(t, e, 2)
	a := e.active[0]
	if a.releasedPR != 1 || !m.prs[1].Merged {
		t.Fatal("expected one native merge awaiting confirmation")
	}
	c := hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 2)
	if a.releasedPR != 0 || len(a.prs) != 1 || a.prs[0].Number != 2 || fmt.Sprint(m.statuses) != "[head-1:success]" {
		t.Fatalf("paused release=%d remaining=%v statuses=%v", a.releasedPR, numbersOf(a.prs), m.statuses)
	}
	c.Action, c.ID = "unhold", "resume"
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 5)
	if fmt.Sprint(m.merged) != "[1 2]" {
		t.Fatalf("resume: %v", m.merged)
	}
}

func TestHeldFailureRecordedOnce(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		e, s, q := holdEngine(t, 0, m)
		var logs strings.Builder
		e.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		drive(t, e, 1)
		c := hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review", Cancel: cancel}
		if _, err := s.Apply(q, "operator", c); err != nil {
			t.Fatal(err)
		}
		m.runStatus = "failure"
		drive(t, e, 1)
		m.runStatus = "success"
		drive(t, e, 4)
		if strings.Count(logs.String(), `"event":"gate_failure"`) != 1 || len(e.trees) != 0 || len(m.bounced) != 0 || fmt.Sprint(m.merged) != "[2]" {
			t.Fatalf("held failure lost or used for rejection: cancel=%v logs=%s", cancel, logs.String())
		}
	}
}

func TestQuarantineResetOnSuccess(t *testing.T) {
	for _, reset := range []bool{false, true} {
		m := newMock(-1, 1)
		e, s, q := holdEngine(t, 2, m)
		s.ResetOnSuccess = reset
		sha := strings.Repeat("a", 40)
		m.prs[1].Head.Sha = sha
		if held, err := s.Failure(q, 1, sha, "first"); err != nil || held {
			t.Fatalf("first failure: %v %v", held, err)
		}
		drive(t, e, 1)
		e.observeGate(t.Context(), e.active[0], "success")
		if held, err := s.Failure(q, 1, sha, "second"); err != nil || held == reset {
			t.Fatalf("reset=%v held=%v err=%v", reset, held, err)
		}
	}
}

func TestUnavailableHoldStorageStopsAdmissionAndRelease(t *testing.T) {
	for _, staged := range []bool{false, true} {
		m := newMock(-1, 1)
		e, s, _ := holdEngine(t, 0, m)
		if staged {
			drive(t, e, 1)
		}
		before := len(m.staged)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != before || len(m.statuses) != 0 {
			t.Fatalf("advanced without holds: staged=%v statuses=%v err=%v", m.staged, m.statuses, err)
		}
	}
}

func TestHoldReplacementDuringRefresh(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	m.prs[1].Head.Sha = strings.Repeat("a", 40)
	c := hold.Command{ID: "first", Action: "hold", Scope: "pr", PR: 1, Reason: "review", OnPush: true, SHA: m.prs[1].Head.Sha}
	apply := func() {
		t.Helper()
		if _, err := s.Apply(q, "operator", c); err != nil {
			t.Fatal(err)
		}
	}
	apply()
	m.beforeGetPR = func(int) {
		c.ID, c.Action, c.OnPush, c.SHA = "resume", "unhold", false, ""
		apply()
		c.ID, c.Action, c.OnPush, c.SHA = "second", "hold", true, strings.Repeat("b", 40)
		apply()
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, err := s.Read(q)
	if err != nil || len(state.Holds) != 1 || state.Holds[0].ID != "second" {
		t.Fatalf("stale lookup released replacement: %v %v", state, err)
	}
}

func (m *mock) CancellationResult(_ context.Context, _, _, branch, sha string, run int64) (string, error) {
	if run == 7 && branch != "" && sha != "" && m.runStatus == "cancelled" {
		return "cancelled", nil
	}
	if branch != "stage" || sha != "tip" || run != 42 {
		return "", fmt.Errorf("wrong cancellation target")
	}
	return "cancelled", nil
}

func TestInterruptedCancellation(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	sha := strings.Repeat("a", 40)
	s.Publish(q, map[string]hold.Batch{"stage": {SHA: "tip", Members: map[int]string{1: sha}}})
	c := hold.Command{ID: "stop", Action: "cancel_hold", Scope: "sha", PR: 1, SHA: sha, Stage: "stage", Run: 42, Reason: "review"}
	event, err := s.ApplySelected(q, "operator", c, "tip")
	if err != nil {
		t.Fatal(err)
	}
	event.Result = "sent"
	if err := s.Finish(event); err != nil {
		t.Fatal(err)
	}
	if state, err := s.Read(q); err != nil || len(state.Pending) != 1 {
		t.Fatalf("accepted POST lost its pending confirmation: %v %v", state, err)
	}
	restored := New(e.cfg, m, m)
	restored.now = func() time.Time { return time.Now().Add(time.Minute) }
	if err := restored.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, err := s.Receipt(q, "operator", c)
	if err != nil || got.Result != "cancelled" || !restored.holds.Match(1, sha).Held {
		t.Fatalf("unresolved cancellation: %+v %v", got, err)
	}
}

func TestQuarantineResetStorageFailure(t *testing.T) {
	for _, held := range []bool{false, true} {
		m := newMock(-1, 1)
		e, s, q := holdEngine(t, 2, m)
		s.ResetOnSuccess = true
		drive(t, e, 1)
		if held {
			if _, err := s.Apply(q, "operator", hold.Command{ID: "hold", Action: "hold", Scope: "queue", Reason: "review"}); err != nil {
				t.Fatal(err)
			}
		}
		a := e.active[0]
		m.runStatus = "success"
		m.beforeRunStatus = func(string) { s.Close() }
		if err := e.Reconcile(t.Context()); err == nil || a.outcome != "" || len(e.active) != 1 {
			t.Fatalf("advanced before reset: held=%v outcome=%q err=%v", held, a.outcome, err)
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
			drive(t, e, 1)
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
				value, err := s.Report(q)(t.Context(), true)
				if err != nil || fmt.Sprint(value.(preview).Batch) != "[2]" {
					t.Errorf("preview ignored captured heads: %+v %v", value, err)
				}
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
			drive(t, e, 1)
			event, err := s.Apply(q, "alice", c)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "ready" && (len(event.Members) != 1 || event.Members[2] != "head-2") ||
				mode != "ready" && len(event.Members) != 0 {
				t.Fatalf("receipt includes unselected heads: %v", event.Members)
			}
			m.addPR(4)
			drive(t, e, 1)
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

func TestDrainKeepsAdmittedWork(t *testing.T) {
	m := newMock(2, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	drive(t, e, 1)
	m.addPR(3)
	apply := func(id, action, target string) error {
		_, err := s.Apply(q, "alice", hold.Command{ID: id, Action: action, Scope: "queue", Reason: "maintenance", IfHold: target})
		return err
	}
	if err := apply("stop", "drain", ""); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 12)
	if fmt.Sprint(m.merged) != "[1]" || !m.bounced[2] {
		t.Fatalf("drain: merged %v bounced %v", m.merged, m.bounced)
	}
	if apply("bad", "resume", "alice/other") != hold.ErrConflict {
		t.Fatal("resumed a different drain")
	}
	if apply("pause", "hold", "") != nil || apply("start", "resume", "alice/stop") != nil {
		t.Fatal("hold and drain could not coexist")
	}
	drive(t, e, 2)
	if len(m.merged) != 1 {
		t.Fatal("resume cleared a queue hold")
	}
	if err := apply("release", "unhold", "alice/pause"); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 5)
	if fmt.Sprint(m.merged) != "[1 3]" {
		t.Fatalf("resume: %v", m.merged)
	}
}

type infraForge struct{ *mock }

func (infraForge) GatePolicy() string { return "signal" }

type infraSibling struct{ *siblingStage }

func (infraSibling) GatePolicy() string { return "signal" }

func TestInfrastructureRetryWaitsForSibling(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	s.InfraThreshold, s.Cooldown, s.MaxTests = 3, time.Minute, 1
	f := &siblingStage{mock: m, busy: true}
	e.fc = infraSibling{f}
	m.runStatus = "infrastructure_error"
	drive(t, e, 3)
	if len(m.staged) != 1 || len(e.active) != 1 {
		t.Fatalf("retried with a live sibling: %v", m.staged)
	}
	branch := m.stagingBranches[0]
	f.busy, f.err = false, hold.ErrConflict
	if err := e.Reconcile(t.Context()); err != f.err {
		t.Fatalf("missing sibling lookup error: %v", err)
	}
	slots, err := s.Reservations(q)
	if _, ok := slots[branch]; err != nil || !ok {
		t.Fatalf("lost the sibling reservation: %v, %v", slots, err)
	}
	f.err = nil
	drive(t, e, 1)
	m.runStatus = "running"
	drive(t, e, 1)
	state, err := s.Read(q)
	if err != nil || state.Outage == nil || len(state.Outage.Attempts) != 1 || !state.Outage.Attempts[branch] ||
		len(m.staged) != 2 || m.stagingBranches[1] == branch || len(m.bounced) != 0 {
		t.Fatalf("expected a single retry: %+v, %v, %v", state, m.staged, err)
	}
}

func TestInfrastructureProbe(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.fc = infraForge{m}
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "infrastructure_error"
	drive(t, e, 10)
	state, err := s.Read(q)
	if err != nil || state.Outage == nil || len(state.Outage.Attempts) != 2 ||
		fmt.Sprint(m.staged) != "[[1 2] [1 2]]" || len(m.bounced) != 0 {
		t.Fatalf("budget: %+v %v staged=%v bounced=%v", state, err, m.staged, m.bounced)
	}
	for _, batch := range []string{"[]", "[1 2]"} {
		value, err := s.Report(q)(t.Context(), true)
		if err != nil {
			t.Fatal(err)
		}
		p := value.(preview)
		if fmt.Sprint(p.Batch) != batch || len(p.Rows) != 2 || (p.Rows[0].Code == "outage") != (batch == "[]") {
			t.Fatalf("expected probe candidates %s, got %+v", batch, p)
		}
		now = state.Outage.Until
	}
	m.runStatus = "running"
	drive(t, e, 3)
	if len(m.staged) != 3 {
		t.Fatalf("expected one probe: %v", m.staged)
	}
	m.runStatus = "success"
	drive(t, e, 1)
	if state, err := s.Read(q); err != nil || state.Outage != nil {
		t.Fatalf("probe did not recover: %v %v", state, err)
	}
}

func TestExplainReadsOnly(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Hour
	m.automerge[3] = false
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"build"}}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "build", Status: "success"}}
	if _, err := s.Apply(q, "alice", hold.Command{ID: "one", Action: "hold", Scope: "pr", PR: 4, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 1)
	before := s.Window(q).ID
	report, err := s.Report(q)(t.Context(), false)
	if err != nil {
		t.Fatal(err)
	}
	rows := report.([]explanation)
	if len(rows) != 4 || rows[0].Position != 1 || rows[0].Code != "linger" ||
		rows[1].Code != "blocked" || !strings.Contains(rows[1].Reason, "build") ||
		rows[2].Code != "unscheduled" || rows[3].Code != "held" ||
		before == "" || s.Window(q).ID != before || len(m.staged) != 0 {
		t.Fatalf("unexpected explanation: %+v", rows)
	}
}

func TestDeclaredDependency(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	// Exercise the public JSON shape, including a prerequisite with a higher PR number.
	if err := json.Unmarshal([]byte(`{"body":"Depends-On: #2"}`), m.prs[1]); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 1)
	if fmt.Sprint(m.staged) != "[[1 2]]" {
		t.Fatal("disabled dependency policy changed admission")
	}
	if data, err := json.Marshal(m.prs[1]); err != nil || !strings.Contains(string(data), "Depends-On: #2") {
		t.Fatal("lost the dependency declaration")
	}
}

func TestDependencyOrderAndCycle(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Policy.Dependencies = true
	m.prs[1].Body, m.prs[2].Body = "Depends-On: #2", "Depends-On: #1"
	drive(t, e, 1)
	why, err := dependencyBlocker(t.Context(), m, "o", "r", *m.prs[1])
	if err != nil || !strings.Contains(why, "cycle") || len(m.staged) != 0 {
		t.Fatalf("cycle: %q %v staged=%v", why, err, m.staged)
	}
	m.prs[2].Body = ""
	drive(t, e, 8)
	if fmt.Sprint(m.merged) != "[2 1]" || fmt.Sprint(m.staged) != "[[2] [1]]" {
		t.Fatalf("dependency order: %v %v", m.merged, m.staged)
	}
}

func TestPreviewRespectsPendingCancellation(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	sha := strings.Repeat("a", 40)
	m.prs[1].Head.Sha = sha
	e.publishBatches()
	s.Publish(q, map[string]hold.Batch{"stage": {SHA: "tip", Members: map[int]string{1: sha}}})
	c := hold.Command{ID: "stop", Action: "cancel", Scope: "sha", PR: 1, SHA: sha, Stage: "stage", Run: 42, Reason: "review"}
	if _, err := s.ApplySelected(q, "operator", c, "tip"); err != nil {
		t.Fatal(err)
	}
	value, err := s.Report(q)(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	drive(t, e, 1)
	if out := value.(preview); len(out.Batch) != 0 || len(m.staged) != 0 {
		t.Fatalf("preview %v, staged %v", out.Batch, m.staged)
	}
}

func TestDryRunLeavesQueueUntouched(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.MaxBatch = 2
	m.prs[1].Mergeable = new(bool)
	e.publishBatches()
	for range 2 {
		report, err := s.Report(q)(t.Context(), true)
		if err != nil {
			t.Fatal(err)
		}
		out := report.(preview)
		if fmt.Sprint(out.Batch) != "[1 2]" || out.Rows[0].Mergeable == nil || out.Rows[1].Mergeable != nil ||
			out.Combined != "unknown" || len(m.staged)+len(m.statuses)+len(e.pending)+len(e.active) != 0 {
			t.Fatalf("preview: %+v", out)
		}
	}
}

func TestCapacityAcrossEngines(t *testing.T) {
	m := newMock(-1, 1)
	first, store, _ := holdEngine(t, 0, m)
	store.MaxTests = 1
	cfg := first.cfg
	cfg.Repo = "other"
	n := newMock(-1, 2)
	second := New(cfg, n, n)
	m.runStatus = "running"
	drive(t, first, 1)
	drive(t, second, 3)
	if len(m.staged) != 1 || len(n.staged) != 0 || len(second.rootAnchor) > 0 {
		t.Fatalf("capacity exceeded or anchor leaked: %v %v %v", m.staged, n.staged, second.rootAnchor)
	}
	m.runStatus = "success"
	drive(t, first, 3)
	drive(t, second, 1)
	if fmt.Sprint(n.staged) != "[[2]]" {
		t.Fatalf("slot not released: %v", n.staged)
	}
}

func TestMissingGateReusesSingleSlot(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatusSet = true
	e, s, _ := holdEngine(t, 0, m)
	s.MaxTests = 1
	now := time.Now()
	e.now = func() time.Time { return now }
	drive(t, e, 1)
	now = now.Add(missingGateGrace(0))
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 2 || len(e.active) != 1 || e.active[0].missingGateRetries != 1 {
		t.Fatalf("single-slot retry stalled: %v", m.staged)
	}
}

func (m *mock) StageBusy(context.Context, string, string, string, string) (bool, error) {
	return m.runStatus == "running", m.runStatusErr
}

func TestTimeoutKeepsBusySlot(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatus = "running"
	e, s, _ := holdEngine(t, 0, m)
	s.MaxTests = 1
	e.cfg.GateTimeout = time.Second
	now := time.Now()
	e.now = func() time.Time { return now }
	drive(t, e, 1)
	now = now.Add(time.Minute)
	drive(t, e, 1)
	if len(m.staged) != 1 {
		t.Fatalf("duplicated running test: %v", m.staged)
	}
}

func TestRestartReconcilesUncheckpointedSlot(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	if ok, err := s.Capacity(q, "orphan", "", map[string]bool{}, time.Now().Add(-time.Hour)); err != nil || !ok {
		t.Fatal(ok, err)
	}
	now := time.Now()
	e.now = func() time.Time { return now }
	m.runStatus = "running"
	drive(t, e, 2)
	if len(m.staged) != 0 {
		t.Fatalf("reused a live reservation after restart: %v", m.staged)
	}
	now = now.Add(time.Minute)
	m.runStatus = "success"
	drive(t, e, 2)
	if len(m.staged) != 1 {
		t.Fatalf("did not release a completed reservation: %v", m.staged)
	}
}

func TestHeldTimeoutKeepsRunningAttempt(t *testing.T) {
	for _, limit := range []int{0, 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			checkHeldTimeout(t, limit)
		})
	}
}

func checkHeldTimeout(t *testing.T, limit int) {
	t.Helper()
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = limit
	e.cfg.GateTimeout = time.Minute
	m.runStatus = "running"
	drive(t, e, 1)
	if _, err := s.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	e.now = func() time.Time { return time.Now().Add(time.Hour) }
	drive(t, e, 2)
	if len(m.staged) != 1 {
		t.Fatal("overbooked running slot", m.staged)
	}
	m.runStatus = "success"
	drive(t, e, 4)
	if fmt.Sprint(m.merged) != "[2]" {
		t.Fatal("did not resume unaffected PR", m.merged)
	}
}

func TestLastRetryStillRunning(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.GateTimeout = time.Minute
	m.runStatus = "running"
	drive(t, e, 1)
	e.active[0].missingGateRetries = missingGateMaxRetries
	e.now = func() time.Time { return time.Now().Add(time.Hour) }
	drive(t, e, 1)
	if len(e.active) != 1 || len(m.staged) != 1 || m.bounced[1] {
		t.Fatal("retired a running final attempt", m.staged, m.bounced)
	}
	m.runStatus = "success"
	drive(t, e, 3)
	if fmt.Sprint(m.merged) != "[1]" {
		t.Fatal("lost final result", m.merged)
	}
}
