package engine

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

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
		if fmt.Sprint(m.merged) != "[2]" || len(m.bounced) != 0 || len(e.trees) != 0 || fmt.Sprint(m.staged) != "[[1 2] [2]]" {
			t.Fatalf("cancel=%v merged=%v staged=%v", cancel, m.merged, m.staged)
		}
		m.prs[1].Head.Sha = strings.Repeat("b", 40)
		drive(e, 3)
		if fmt.Sprint(m.merged) != "[2 1]" {
			t.Fatalf("new head stayed blocked: %v", m.merged)
		}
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
	drive(e, 3)
	if len(m.staged) != 0 {
		t.Fatal("started a paused queue")
	}
	c.Action, c.ID = "unhold", "resume"
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	drive(e, 5)
	state, err := s.Read(q)
	if err != nil || !state.Match(1, m.prs[1].Head.Sha).Held || len(m.staged) != 1 || m.bounced[1] {
		t.Fatalf("quarantine: %+v attempts=%v err=%v", state, m.staged, err)
	}
}
