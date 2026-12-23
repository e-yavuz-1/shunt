package engine

import (
	"context"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

type interruptedAdmission struct{ *mock }

func (m interruptedAdmission) UpsertComment(_ context.Context, _, _ string, n int, _, _, _ string) error {
	m.prs[n].Head.Sha = "replacement"
	m.scheduleLive[n] = true
	return nil
}

func (m interruptedAdmission) ScheduleAutomerge(context.Context, string, string, int, string, string) (forge.ScheduleAutomergeResult, error) {
	return forge.ScheduleAutomergeResult{}, forge.ErrUnavailable
}

func TestBouncePreservesReplacementSchedule(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main"}, interruptedAdmission{m}, m)
	e.bounce(t.Context(), 1, "head-1", "failed", "failure", "")
	if m.prs[1].Head.Sha != "replacement" || !m.scheduleLive[1] {
		t.Fatal("old rejection cancelled a newly scheduled head")
	}
}

func TestMergeStrikesSurviveInterruptedAdmission(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	e.fc = interruptedAdmission{m}
	e.mergeStrikes = map[string]int{"head-1": 1, "head-2": 1, "old": 1}
	if _, err := s.Apply(q, "alice", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e.mergeStrikes["head-1"] != 1 || e.mergeStrikes["head-2"] != 1 || len(e.mergeStrikes) != 2 {
		t.Fatalf("expected held and temporarily unavailable heads only, got %v", e.mergeStrikes)
	}
}
