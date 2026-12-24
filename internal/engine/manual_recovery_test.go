package engine

import (
	"context"
	"testing"
	"time"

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
			drive(e, 1)
			c := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
			if _, err := s.Apply(q, "operator", c); err != nil {
				t.Fatal(err)
			}
			drive(e, 1)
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
				drive(e, 1)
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
				drive(New(e.cfg, m, m), 1)
				if len(m.staged) != 1 {
					t.Fatalf("manual restart repeated work: %v", m.staged)
				}
				state, err := s.Read(q)
				if err != nil || len(state.Manual) != 0 || len(state.Holds) != 1 ||
					!state.Match(1, r.Members[1]).Held || state.Match(1, "replacement").Held {
					t.Fatalf("expected one exact recovery hold: %+v, %v", state, err)
				}
				m.addPR(2)
				drive(New(e.cfg, m, m), 1)
				if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 {
					t.Fatalf("recovery affected unrelated work: %v", m.staged)
				}
			}
		})
	}
}
