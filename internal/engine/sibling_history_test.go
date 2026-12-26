package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/rbtr/shunt/internal/hold"
)

type siblingStage struct {
	*mock
	busy bool
	err  error
}

func (s *siblingStage) StageBusy(context.Context, string, string, string, string) (bool, error) {
	return s.busy, s.err
}

func TestCancelledGateWaitsForSibling(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, store, q := holdEngine(t, 0, m)
	store.MaxTests = 1
	f := &siblingStage{mock: m, busy: true}
	e.fc = f
	m.runStatus = "cancelled"
	drive(t, e, 2)
	m.runStatus = "running"
	drive(t, e, 1)
	if len(m.staged) != 1 || len(e.active) != 1 {
		t.Fatalf("started replacement with live sibling: %v", m.staged)
	}
	branch := m.stagingBranches[0]
	m.runStatus = "cancelled"
	f.busy, f.err = false, errors.New("run lookup unavailable")
	if err := e.Reconcile(t.Context()); !errors.Is(err, f.err) {
		t.Fatalf("missing sibling lookup error: %v", err)
	}
	slots, err := store.Reservations(q)
	if _, ok := slots[branch]; err != nil || !ok || len(m.staged) != 1 {
		t.Fatalf("lost reservation while sibling status unknown: %v %v", slots, err)
	}
	f.err = nil
	drive(t, e, 1)
	m.runStatus = "running"
	drive(t, e, 1)
	if len(m.staged) != 2 || m.stagingBranches[1] == branch {
		t.Fatalf("expected one replacement after sibling stopped: %v", m.stagingBranches)
	}
}

func TestPartialHoldWaitsForGateSibling(t *testing.T) {
	// A successful alternative can leave the full workflow running.
	for _, outcome := range []string{"cancelled", "failure", "error", "success"} {
		t.Run(outcome, func(t *testing.T) { checkHeldSibling(t, outcome, false) })
	}
	t.Run("prior success", func(t *testing.T) { checkHeldSibling(t, "success", true) })
}

func checkHeldSibling(t *testing.T, outcome string, observed bool) {
	m := newMock(-1, 1, 2)
	e, store, q := holdEngine(t, 0, m)
	store.MaxTests = 1
	f := &siblingStage{mock: m, busy: true}
	e.fc = f
	m.runStatus = "running"
	drive(t, e, 1)
	if len(m.staged) != 1 || len(m.staged[0]) != 2 {
		t.Fatalf("expected both PRs in the first attempt: %v", m.staged)
	}
	branch := m.stagingBranches[0]
	if observed {
		e.capacityDirty = true
		if err := e.observeGate(t.Context(), e.active[0], outcome); err != nil {
			t.Fatal(err)
		}
	}
	c := hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "investigate"}
	if _, err := store.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	m.runStatus = outcome
	drive(t, e, 2)
	if len(m.staged) != 1 {
		t.Fatalf("retested the unheld PR while a sibling was running: %v", m.staged)
	}
	slots, err := store.Reservations(q)
	if _, ok := slots[branch]; err != nil || !ok {
		t.Fatalf("lost the live sibling's reservation: %v, %v", slots, err)
	}
	f.busy = false
	drive(t, e, 1)
	m.runStatus = "running"
	drive(t, e, 1)
	if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 {
		t.Fatalf("expected only the unheld PR after the sibling stopped: %v", m.staged)
	}
}

func TestSpeculativeFailureRecordsSupersededDecision(t *testing.T) {
	m := newMock(1, 1, 2)
	e := traceEngine(m, 8)
	e.cfg.BisectFanout = 2
	e.trees["run"] = &bisectionTree{results: map[string]string{}, gateSHAs: map[string]string{}}
	e.enqueue([]int{1}, []int{2})
	e.markLineage("run", "r", e.pending...)
	e.history.plan("root", "split", 2, e.pending[1])
	drive(t, e, 1)
	if len(e.history.Attempts) != 2 {
		t.Fatal(e.history.Attempts)
	}
	id := e.history.Attempts[1].ID
	drive(t, e, 12)
	a := e.history.find(id)
	if a == nil || a.Gate != "failure" || a.Decision != "superseded" || a.Ended.IsZero() {
		t.Fatalf("discarded speculative attempt: %+v", a)
	}
	if !m.bounced[1] || !m.prs[2].Merged {
		t.Fatal("expected the second PR to land without the failed prefix")
	}
}
