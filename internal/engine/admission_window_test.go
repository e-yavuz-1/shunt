package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

func TestWindowDuringAdmission(t *testing.T) {
	for _, mode := range []string{"unhold", "hold", "drain", "before", "during", "changed", "shared"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1)
			for n := 1; n <= 200; n++ {
				m.addPR(n)
				m.automerge[n] = n <= 20
			}
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
			apply := func(c hold.Command) {
				c.Reason = "review"
				if _, err := s.Apply(q, "alice", c); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "unhold" {
				if _, err := s.HoldRunNow(q, "failed", map[int]string{1: "head-1"}, "failure"); err != nil {
					t.Fatal(err)
				}
			}
			drive(t, e, 1)
			cmd := hold.Command{Action: "run_now", ID: "start", Scope: "queue", Window: s.Window(q).ID}
			if mode == "before" {
				apply(cmd)
			}
			reads := 0
			m.beforeAutomergeState = func(n int) {
				reads++
				if reads != 5 || mode == "before" {
					return
				}
				switch mode {
				case "unhold":
					apply(hold.Command{Action: "unhold", ID: "resume", Scope: "batch", Batch: "failed", IfHold: "system:run-now/failed"})
				case "hold":
					apply(hold.Command{Action: "hold", ID: "pause", Scope: "pr", PR: 1})
				case "drain":
					apply(hold.Command{Action: "drain", ID: "stop", Scope: "queue"})
				case "shared":
					m.prs[200].Head.Sha = "head-1"
					apply(cmd)
				case "changed":
					m.prs[1].Head.Sha = "other"
					m.automerge[21] = true
					apply(cmd)
				default:
					apply(cmd)
				}
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			window := s.Window(q)
			switch mode {
			case "unhold":
				if len(window.Members) != 20 || window.Members[1] != "head-1" {
					t.Errorf("stale hold: %v", window.Members)
				}
			case "hold":
				if len(window.Members) != 19 || window.Members[1] != "" {
					t.Errorf("included held PR: %v", window.Members)
				}
			case "drain":
				if window.ID != "" || len(m.staged) != 0 {
					t.Error("published a drained window")
				}
			default:
				first := 1
				if mode == "changed" || mode == "shared" {
					first = 2
				}
				if len(m.staged) != 1 || len(m.staged[0]) != 21-first || m.staged[0][0] != first || m.staged[0][20-first] != 20 {
					t.Errorf("wrong manual selection: %v", m.staged)
				}
				if reads > 25 {
					t.Errorf("scanned unrelated histories: %d", reads)
				}
			}
		})
	}
}

func TestWindowExpiresDuringAdmission(t *testing.T) {
	m := newMock(-1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.BatchLinger = time.Hour
	now := time.Now()
	e.now = func() time.Time { return now }
	s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
	drive(t, e, 1)
	cmd := hold.Command{Action: "run_now", ID: "start", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
	if _, err := s.Apply(q, "alice", cmd); err != nil {
		t.Fatal(err)
	}
	m.addPR(1)
	m.beforeAutomergeState = func(int) { now = now.Add(time.Hour) }
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	event, err := s.Receipt(q, "alice", cmd)
	if err != nil || event.Result != "expired" || len(m.staged) != 1 || len(m.staged[0]) != 2 || m.staged[0][0] != 1 {
		t.Fatalf("expired request changed normal order: %v %v %v", event.Result, m.staged, err)
	}
}
