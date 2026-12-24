package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type retiringQueue struct {
	*mock
	retire func()
}

func (q retiringQueue) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	q.retire()
	return q.mock.ListOpenPRs(ctx, owner, repo, base)
}

func (q retiringQueue) CommitTrees(context.Context, string, []string) ([]string, error) {
	q.retire()
	return []string{strings.Repeat("b", 40)}, nil
}

func TestForgetRevokesInFlightReports(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 1)
	key, reports := e.metricLabels(), e.cfg.Reports
	sha := strings.Repeat("a", 40)
	a := Attempt{ID: "id", StagingSHA: sha, TreeSHA: strings.Repeat("b", 40), Decision: "merged", Gate: "success",
		Members: []TraceMember{{PR: 1, SHA: sha, MergedSHA: sha, ReleasedAt: time.Now(), MergedAt: time.Now()}}}
	e.history = journal{Attempts: []Attempt{a}, dirty: true}
	for _, forget := range []bool{false, true} {
		q := retiringQueue{m, func() {
			if forget {
				reports.Forget(key)
			}
			// A replacement can appear under the same key before the read finishes.
			e.publishReport()
		}}
		e.fc, e.st = q, q
		e.publishReport()
		var want error
		if forget {
			want = ErrNoReport
		}
		rows, err := reports.Explain(t.Context(), key)
		if !errors.Is(err, want) || forget && len(rows) != 0 {
			t.Errorf("explain after forget=%t: %v, %v", forget, rows, err)
		}
		page, err := reports.History(t.Context(), key, HistoryFilter{Attempt: "id", Verify: true})
		if !errors.Is(err, want) || forget && len(page.Attempts) != 0 {
			t.Errorf("history after forget=%t: %v, %v", forget, page, err)
		}
	}
}
