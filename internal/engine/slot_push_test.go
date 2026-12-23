package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/gitops"
)

type lostPushReply struct{ *mock }

func (s lostPushReply) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (string, int, error) {
	if _, _, err := s.mock.BuildStaging(ctx, base, branch, refs); err != nil {
		return "", 0, err
	}
	return "", 0, errors.New("lost push response")
}

func TestSlotSurvivesLostPushReply(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	now := time.Now()
	e.now = func() time.Time { return now }
	e.st = lostPushReply{m}
	m.runStatus = "running"
	if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != 1 {
		t.Fatalf("expected one uncertain push: %v, %v", m.staged, err)
	}
	e.st = m
	for _, delay := range []time.Duration{time.Second, time.Minute} {
		now = now.Add(delay)
		if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
			t.Fatalf("duplicated a running attempt: %v, %v", m.staged, err)
		}
		slots, err := s.Reservations(q)
		if err != nil || len(slots) != 1 || slots[m.stagingBranches[0]].IsZero() {
			t.Fatalf("lost the original reservation: %v, %v", slots, err)
		}
	}
	m.runStatus = "cancelled"
	now = now.Add(time.Minute)
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 2 {
		t.Fatalf("could not retry after stop: %v, %v", m.staged, err)
	}
}
