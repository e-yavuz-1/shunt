package engine

import (
	"context"
	"testing"
	"time"
)

type busyStage struct{ *mock }

func (busyStage) StageBusy(context.Context, string, string, string, string) (bool, error) {
	return true, nil
}

func TestSlotSurvivesTerminalGate(t *testing.T) {
	for _, outcome := range []string{"failure", "success"} {
		m := newMock(-1, 1, 2)
		e, s, q := holdEngine(t, 0, m)
		s.MaxTests = 1
		e.fc = busyStage{m}
		m.runStatus = outcome
		for range 2 {
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		q.Repo = "another"
		if ok, err := s.Capacity(q, "other", "", nil, e.now()); err != nil || ok {
			t.Fatalf("%s released a busy slot: %v, %v", outcome, ok, err)
		}
	}
}

func TestSlotSurvivesLeaseGap(t *testing.T) {
	m := newMock(-1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	e = New(e.cfg, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * e.cfg.LeaseTTL)
	if ok, err := s.Capacity(q, "other-leader", "", nil, now); err != nil || !ok {
		t.Fatal(ok, err)
	}
	now = now.Add(2 * e.cfg.LeaseTTL)
	m.addPR(1)
	m.runStatus = "running"
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 0 {
		t.Fatalf("lost the intervening leader's slot: %v %v", m.staged, err)
	}
}
