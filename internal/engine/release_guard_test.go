package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/rbtr/shunt/internal/gitops"
)

type failFirstFetch struct {
	*mock
	failed bool
}

func (s *failFirstFetch) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (gitops.Staging, int, error) {
	if !s.failed {
		s.failed = true
		return gitops.Staging{}, 0, errors.New("fetch unavailable")
	}
	return s.mock.BuildStaging(ctx, base, branch, refs)
}

func TestFetchRetryPreservesSplitOrder(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue"}, m, &failFirstFetch{mock: m})
	e.enqueue([]int{1}, []int{2})
	if err := e.Reconcile(t.Context()); err == nil {
		t.Fatal("expected fetch error")
	}
	drive(e, 6)
	if got := fmt.Sprint(m.merged); got != "[1 2]" {
		t.Fatalf("merge order after fetch failure: %s", got)
	}
}
