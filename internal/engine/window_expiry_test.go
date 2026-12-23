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
	drive(e, 1)
	c := hold.Command{ID: "once", Action: "run_now", Scope: "queue", Reason: "ready", Window: s.Window(q).ID}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	m.addPR(1)
	now = now.Add(e.cfg.BatchLinger)
	drive(e, 1)
	event, err := s.Receipt(q, "alice", c)
	if err != nil || event.Result != "expired" || fmt.Sprint(m.staged) != "[[1 2]]" {
		t.Fatalf("deadline result=%q staged=%v err=%v", event.Result, m.staged, err)
	}
	drive(e, 1)
	if fmt.Sprint(e.pending) != "[[1] [2]]" {
		t.Fatalf("normal isolation lost: %v", e.pending)
	}
}
