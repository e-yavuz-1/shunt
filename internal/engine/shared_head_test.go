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

func TestSharedHeadDoesNotBlockOtherHeads(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	m.prs[2].Base.Ref = "other"
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 1)
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	for _, row := range rows {
		if row.PR == 1 && (row.Eligible || row.Code != "shared_head") {
			t.Fatal(row)
		}
	}
	drive(e, 4)
	if !m.prs[3].Merged || len(m.merged) != 1 {
		t.Fatal(m.merged)
	}
}
