package engine

import (
	"context"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestExplainBouncedHead(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue", Reports: &Reports{}, RejectBouncedHeads: true}, m, m)
	drive(e, 2)
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || !m.bounced[1] || len(rows) != 1 || rows[0].Code != "rejected" || rows[0].Next != "Push a new commit" {
		t.Fatalf("after bounce: %v, %v", rows, err)
	}
}

func TestExplainSplitOrder(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4)
	e := New(Config{Base: "main", Reports: &Reports{}}, m, m)
	e.enqueue([]int{1}, []int{2})
	a := &activeBatch{prs: []forge.PullRequest{*m.prs[3], *m.prs[4]}}
	e.active = append(e.active, a)
	e.publishReport()
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 4 || e.readyToResolve(a) || rows[0].PR != 1 || rows[0].Position != 1 || rows[2].PR != 3 || rows[2].Position != 3 {
		t.Fatalf("split order: %v, %v", rows, err)
	}
}

type staleSchedule struct{ *mock }

func (staleSchedule) AutomergeState(context.Context, string, string, int) (forge.AutomergeState, error) {
	return forge.AutomergeState{Scheduled: true, HeadSHA: "previous"}, nil
}

func TestExplainStaleSchedule(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", Reports: &Reports{}}, staleSchedule{m}, m)
	e.publishReport()
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 1 || rows[0].Code != "stale_schedule" || rows[0].Eligible {
		t.Fatal(rows, err)
	}
}
