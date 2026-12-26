package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
)

func TestRunNowCapacityAndRestart(t *testing.T) {
	for _, mode := range []string{"bisect", "hold"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			m.runStatus = "running"
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			s.RunNowFailure = mode
			s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
			other := q
			other.Repo = "other"
			if mode == "bisect" {
				s.MaxTests = 1
				if ok, err := s.Capacity(other, "busy", "", map[string]bool{}, time.Now()); !ok || err != nil {
					t.Fatal("reservation", err)
				}
			}
			drive(t, e, 1)
			c := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
			if _, err := s.Apply(q, "operator", c); err != nil {
				t.Fatal(err)
			}
			drive(t, e, 1)
			r, err := s.Receipt(q, "operator", c)
			if err != nil || r.Members[1] != m.prs[1].Head.Sha {
				t.Fatal("missing receipt", err, r)
			}
			if mode == "bisect" {
				if len(m.staged) != 0 || len(e.pending) == 0 {
					t.Fatal("not pending")
				}
				m.prs[1].Head.Sha = "replacement"
				m.automergeAt[1] = time.Now()
				if _, err := s.Capacity(other, "", "", map[string]bool{}, time.Now()); err != nil {
					t.Fatal(err)
				}
				drive(t, e, 1)
				if len(m.staged) != 0 {
					t.Fatalf("accelerated replacement: %v", m.staged)
				}
				state, err := s.Read(q)
				if err != nil || len(state.Manual) != 0 || len(state.Holds) != 0 {
					t.Fatalf("replacement inherited the manual decision: %+v, %v", state, err)
				}
			} else {
				if len(m.staged) != 1 {
					t.Fatal("expected active attempt")
				}
				e.cfg.BatchLinger = 0
				drive(t, New(e.cfg, m, m), 1)
				if len(m.staged) != 1 {
					t.Fatalf("manual restart repeated work: %v", m.staged)
				}
				state, err := s.Read(q)
				if err != nil || len(state.Manual) != 0 || len(state.Holds) != 1 ||
					!state.Match(1, r.Members[1]).Held || state.Match(1, "replacement").Held {
					t.Fatalf("expected one exact recovery hold: %+v, %v", state, err)
				}
				m.addPR(2)
				drive(t, New(e.cfg, m, m), 1)
				if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 {
					t.Fatalf("recovery affected unrelated work: %v", m.staged)
				}
			}
		})
	}
}

type lostStageResponse struct {
	*mock
	store *memoryCheckpointStore
}

func (s lostStageResponse) BuildStaging(ctx context.Context, base, anchor, branch string, refs []gitops.MergedRef) (string, int, error) {
	if s.store.saved != nil && len(s.store.saved.Pending)+len(s.store.saved.Active) != 0 {
		return "", 0, errors.New("manual retry still durable at push")
	}
	if _, _, err := s.mock.BuildStaging(ctx, base, anchor, branch, refs); err != nil {
		return "", 0, err
	}
	return "", 0, gitops.ErrPush
}

func TestRunNowLostPushResponse(t *testing.T) {
	checkLostPushResponse(t, "initial")
}

func TestRunNowLostPushAfterCapacityWait(t *testing.T) {
	checkLostPushResponse(t, "capacity")
}

func TestRunNowLostRetryResponse(t *testing.T) {
	checkLostPushResponse(t, "retry")
}

func checkLostPushResponse(t *testing.T, mode string) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Hour
	store := &memoryCheckpointStore{}
	e.cfg.Checkpoint = store
	e.st = lostStageResponse{m, store}
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(t, e, 1)
	cmd := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
	if _, err := s.Apply(q, "operator", cmd); err != nil {
		t.Fatal(err)
	}
	if mode == "capacity" {
		s.MaxTests = 1
		other := q
		other.Repo = "busy"
		if ok, err := s.Capacity(other, "active", "", map[string]bool{}, time.Now()); !ok || err != nil {
			t.Fatal("reservation", err)
		}
		if err := e.Reconcile(t.Context()); err != nil || store.saved == nil || len(store.saved.Pending) != 1 {
			t.Fatalf("expected pending manual request while waiting for capacity: %v", err)
		}
		if _, err := s.Capacity(other, "", "", map[string]bool{}, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	want := 1
	if mode == "retry" {
		e.st = m
		drive(t, e, 1)
		m.runStatus, m.runStatusSet = "", true
		e.now = func() time.Time { return time.Now().Add(time.Hour) }
		e.st = lostStageResponse{m, store}
		want++
	}
	if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != want {
		t.Fatalf("expected one ambiguous staging push: %v, %v", m.staged, err)
	}
	e = New(e.cfg, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	state, err := s.Read(q)
	if err != nil || len(m.staged) != want || !state.Match(1, m.prs[1].Head.Sha).Held {
		t.Fatalf("manual push repeated or unguarded: stages=%v holds=%v err=%v", m.staged, state.Holds, err)
	}
}

type lostSplitPush struct {
	*mock
	crash bool
}

func (s lostSplitPush) BuildStaging(ctx context.Context, base, anchor, branch string, refs []gitops.MergedRef) (string, int, error) {
	if _, _, err := s.mock.BuildStaging(ctx, base, anchor, branch, refs); err != nil {
		return "", 0, err
	}
	if s.crash {
		panic(gitops.ErrPush)
	}
	return "", 0, gitops.ErrPush
}

func TestRunNowLostSplitPush(t *testing.T) {
	for _, mode := range []string{"initial", "retry", "crash", "retry-crash", "retry-crash-changed", "retry-crash-parallel"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(1, 1, 2)
			parallel := mode == "retry-crash-parallel"
			if parallel {
				m.addPR(3)
			}
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			e.cfg.Checkpoint = &memoryCheckpointStore{}
			s.RunNowFailure = "bisect"
			s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
			drive(t, e, 1)
			cmd := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
			if _, err := s.Apply(q, "operator", cmd); err != nil {
				t.Fatal(err)
			}
			drive(t, e, 2)
			if len(e.pending) != 2 || len(e.trees) != 1 {
				t.Fatal("expected two split children")
			}
			if parallel {
				// Withdraw the last head so the second child cannot reuse
				// the cached result of the full batch.
				m.automerge[3], m.scheduleLive[3] = false, false
				e.cfg.BisectFanout = 2
			}
			if mode != "initial" && mode != "crash" {
				drive(t, e, 1)
				m.runStatusSet = true
				e.now = func() time.Time { return time.Now().Add(time.Hour) }
			}
			crash := mode != "initial" && mode != "retry"
			e.st = lostSplitPush{m, crash}
			before := len(m.staged)
			func() {
				if crash {
					defer func() {
						if recover() != gitops.ErrPush {
							t.Fatal("expected crash during staging")
						}
					}()
				}
				if err := e.Reconcile(t.Context()); !errors.Is(err, gitops.ErrPush) {
					t.Fatalf("expected lost push response: %v", err)
				}
			}()
			if len(m.staged) != before+1 {
				t.Fatal("missing push")
			}
			m.runStatusSet = false
			if mode == "retry-crash-changed" || parallel {
				m.prs[1].Head.Sha = "changed"
				m.automerge[1] = false
				e.cfg.BatchLinger = 0
			}
			e = New(e.cfg, m, m)
			drive(t, e, 8)
			state, err := s.Read(q)
			if parallel {
				if err != nil || before != 3 || len(m.staged) != before+1 || len(state.Holds) != 2 ||
					!state.Match(1, "head-1").Held || !state.Match(2, "head-2").Held || state.Match(1, "changed").Held || state.Match(3, "head-3").Held {
					t.Fatalf("lost independent recovery holds: %v, %v, %v", state.Holds, m.staged, err)
				}
				return
			}
			if err != nil || !state.Match(1, "head-1").Held || state.Match(1, "changed").Held || state.Match(2, "head-2").Held {
				t.Fatalf("expected only the uncertain child held: %v, %v", state.Holds, err)
			}
			if len(m.staged) != before+2 || len(m.staged[before+1]) != 1 || m.staged[before+1][0] != 2 || !m.prs[2].Merged || m.bounced[1] {
				t.Fatalf("replayed uncertain child or lost sibling: %v", m.staged)
			}
		})
	}
}

func TestRunNowWithdrawalBeforeFreshBatch(t *testing.T) {
	m := newMock(-1, 1)
	m.runStatus = "running"
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger, e.cfg.BatchTarget = time.Hour, 2
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(t, e, 1)
	cmd := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
	if _, err := s.Apply(q, "operator", cmd); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 1)
	m.automerge[1] = false
	m.addPR(2)
	m.addPR(3)
	drive(t, e, 2)
	state, err := s.Read(q)
	if err != nil || len(m.staged) != 2 || len(m.staged[1]) != 2 || m.staged[1][0] != 2 || m.staged[1][1] != 3 {
		t.Fatalf("expected fresh batch after withdrawal: %v, %v", m.staged, err)
	}
	if len(state.Manual) != 0 || len(state.Holds) != 0 {
		t.Fatalf("fresh batch inherited withdrawn manual request: %+v", state)
	}
}

func TestRunNowLostPushAfterPartialHold(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Hour
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	s.MaxTests = 1
	other := q
	other.Repo = "busy"
	if ok, err := s.Capacity(other, "active", "", map[string]bool{}, time.Now()); !ok || err != nil {
		t.Fatal("reservation", err)
	}
	drive(t, e, 1)
	cmd := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
	if _, err := s.Apply(q, "operator", cmd); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 1)
	if _, err := s.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Capacity(other, "", "", map[string]bool{}, time.Now()); err != nil {
		t.Fatal(err)
	}
	e.st = lostSplitPush{m, false}
	if err := e.Reconcile(t.Context()); !errors.Is(err, gitops.ErrPush) || len(m.staged) != 1 || len(m.staged[0]) != 1 || m.staged[0][0] != 2 {
		t.Fatalf("expected ambiguous push for PR 2 alone: %v, %v", m.staged, err)
	}
	if _, err := s.Apply(q, "operator", hold.Command{ID: "release", Action: "unhold", Scope: "pr", PR: 1, IfHold: "operator/pause", Reason: "ready"}); err != nil {
		t.Fatal(err)
	}
	drive(t, New(e.cfg, m, m), 1)
	state, err := s.Read(q)
	if err != nil || state.Match(1, "head-1").Held || !state.Match(2, "head-2").Held || len(m.staged) != 1 {
		t.Fatalf("recovery must hold only the pushed head: %v, %v, %v", state.Holds, m.staged, err)
	}
}
