package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type rerunOnReview struct{ *mock }

func (m rerunOnReview) ProtectedBranch(ctx context.Context, owner, repo, base string) (forge.BranchProtection, error) {
	if m.latestStatus[1].Description == landingClaimDescription {
		m.runStatus = "failure"
	}
	return m.mock.ProtectedBranch(ctx, owner, repo, base)
}

func TestRerunDuringReview(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "merge-queue"}, rerunOnReview{m}, m)
	drive(e, 2)
	if m.runStatus != "failure" || len(m.nativePending) != 0 || len(m.merged) != 0 {
		t.Fatalf("verdict=%s pending=%v merged=%v", m.runStatus, m.nativePending, m.merged)
	}
}

func TestSharedHeadTimeoutKeepsRecovery(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "merge-queue", QueueComments: true}, m, m)
	drive(e, 1)
	m.addPR(2)
	m.prs[2].Base.Ref = "other"
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	m.latestStatus[1] = forge.CommitStatus{Context: "merge-queue", Status: "success", Description: landingSuccessDescription, CreatedAt: time.Now().Add(-2 * nativeMergeTimeout)}
	m.latestStatus[2] = m.latestStatus[1]
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(e.active) != 1 || len(m.statuses) != 0 {
		t.Fatalf("lost recovery while shared: active=%d writes=%v", len(e.active), m.statuses)
	}
	if got := e.queueComments[1]; !strings.Contains(got, "recovering from merge timeout") {
		t.Errorf("missing recovery during shared-head check: %s", got)
	}
	m.prs[2].Head.Sha = "new"
	if err := e.Reconcile(t.Context()); err != nil || len(m.statuses) == 0 {
		t.Fatalf("recovery did not resume: %v %v", m.statuses, err)
	}
}

func TestRetrySkipsSharedHeads(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.prs[2].Base.Ref = "other"
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	e := New(Config{Base: "main"}, m, m)
	e.enqueue([]int{1})
	if started, err := e.startNext(t.Context()); started || err != nil {
		t.Fatalf("shared retry: started=%t err=%v", started, err)
	}
}
