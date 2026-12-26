package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

func TestRunNowDeadlineKeepsNormalOrderAndFailurePolicy(t *testing.T) {
	m := newMock(1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Minute
	now := time.Now()
	e.now = func() time.Time { return now }
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(t, e, 1)
	c := hold.Command{ID: "once", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	m.addPR(1)
	now = now.Add(e.cfg.BatchLinger)
	drive(t, e, 1)
	event, err := s.Receipt(q, "alice", c)
	if err != nil || event.Result != "expired" || fmt.Sprint(m.staged) != "[[1 2]]" {
		t.Fatalf("deadline result=%q staged=%v err=%v", event.Result, m.staged, err)
	}
	drive(t, e, 1)
	if fmt.Sprint(e.pending) != "[[1] [2]]" {
		t.Fatalf("normal isolation lost: %v", e.pending)
	}
}

func TestDrainBeforeRunNowCommit(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Hour
	drive(t, e, 1)
	c := hold.Command{ID: "start", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	request, err := s.Apply(q, "alice", c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(q, "alice", hold.Command{ID: "stop", Action: "drain", Scope: "queue", Reason: "maintenance"}); err != nil {
		t.Fatal(err)
	}
	request.Result = "linger_ended"
	err = s.Finish(request)
	// Lose the engine before it can write another checkpoint.
	drive(t, New(e.cfg, m, m), 2)
	if err != hold.ErrConflict || len(m.staged) != 0 {
		t.Fatalf("finish=%v staged during drain=%v", err, m.staged)
	}
}

func TestRunNowFailure(t *testing.T) {
	for _, mode := range []string{"batch", "single", "restart", "checkpoint", "error", "first-conflict", "later-conflict", "missing", "bisect"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(1, 1)
			if mode != "single" {
				m.addPR(2)
			}
			if mode == "first-conflict" {
				m.conflictPR, m.conflictFirst = 1, true
			} else if mode == "later-conflict" {
				m.conflictPR = 2
			}
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			if mode == "bisect" {
				s.RunNowFailure = "bisect"
			}
			if mode == "checkpoint" {
				e.cfg.Checkpoint = &memoryCheckpointStore{}
			}
			s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
			drive(t, e, 1)
			c := hold.Command{ID: "start", Action: "run_now", Scope: "queue", Reason: "test", Window: s.Window(q).ID}
			if _, err := s.Apply(q, "alice", c); err != nil {
				t.Fatal(err)
			}
			drive(t, e, 1)
			if len(m.staged) != 1 {
				t.Fatal("manual batch did not start")
			}
			if mode == "restart" || mode == "checkpoint" {
				e = New(e.cfg, m, m)
				drive(t, e, 1)
			}
			if mode == "error" {
				m.runStatus = "error"
			} else if mode == "missing" {
				m.runStatusSet = true
				e.active[0].missingGateRetries = missingGateMaxRetries
				e.active[0].phaseSince = e.now().Add(-missingGateGrace(missingGateMaxRetries))
			}
			builds := len(m.staged)
			e.cfg.BatchLinger = 0
			drive(t, e, 5)
			state, err := s.Read(q)
			if mode == "bisect" {
				if err != nil || len(state.Holds) != 0 || len(m.staged) <= builds {
					t.Fatalf("normal isolation lost: %v %v %v", m.staged, state.Holds, err)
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
			m.runStatus, m.runStatusSet = "", false
			m.addPR(3)
			drive(t, e, 5)
			if !m.prs[3].Merged {
				t.Fatal("unrelated work blocked")
			}
			if _, err := s.Apply(q, "alice", hold.Command{ID: "retry", Action: "unhold", Scope: "batch", Batch: h.Batch, IfHold: h.Actor + "/" + h.ID, Reason: "retry"}); err != nil {
				t.Fatal(err)
			}
			m.conflictPR = 0
			drive(t, e, 12)
			if !m.bounced[1] {
				t.Fatal("normal queue inherited manual failure policy")
			}
		})
	}
}
