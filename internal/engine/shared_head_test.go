package engine

import (
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/hold"
)

func TestSharedHeadHoldBeforeRelease(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	drive(e, 1)
	m.addPR(2)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	if _, err := s.Apply(q, "operator", hold.Command{Action: "hold", ID: "pause", Scope: "pr", PR: 2, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	drive(e, 3)
	if strings.Contains(strings.Join(m.statuses, ","), "head-1:success") {
		t.Fatalf("released a held head: %v", m.statuses)
	}
	m.prs[2].Head.Sha = "new"
	drive(e, 5)
	if !m.prs[1].Merged || m.prs[2].Merged {
		t.Fatal(m.merged)
	}
}
