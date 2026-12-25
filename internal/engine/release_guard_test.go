package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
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

func TestSpeculativeFailureSupersededWhileWaiting(t *testing.T) {
	m := newMock(2, 1, 2)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", BisectFanout: 2}, m, m)
	e.enqueue([]int{1}, []int{2})
	drive(e, 1)
	if len(e.active) != 2 {
		t.Fatal("expected both groups in flight")
	}
	first := e.active[0].stagingSHA
	m.beforeRunStatus = func(sha string) {
		m.runStatus = "failure"
		if sha == first {
			m.runStatus = "running"
		}
	}
	drive(e, 1)
	m.beforeRunStatus = nil
	m.runStatus = "success"
	m.prs[1].State = "closed"
	m.scheduleLive[1] = false
	drive(e, 4)
	if m.bounced[2] || fmt.Sprint(m.merged) != "[2]" {
		t.Fatalf("after successful rerun: merged %v, bounced %v", m.merged, m.bounced)
	}
}

func TestSharedHeadReceivesNoQueueStatus(t *testing.T) {
	for _, status := range []string{"success", "failure"} {
		t.Run(status, func(t *testing.T) {
			m := newMock(-1, 1)
			e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue"}, m, m)
			drive(e, 1)
			m.addPR(2)
			m.prs[2].Base.Ref = "other"
			m.prs[2].Head.Sha = m.prs[1].Head.Sha
			m.runStatus = status
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(m.statuses) != 0 || m.bounced[1] {
				t.Fatalf("shared head: statuses %v, bounced %v", m.statuses, m.bounced)
			}
		})
	}
}

func TestExistingLandingClaimAvoidsDuplicateWrite(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue"}, m, m)
	drive(e, 1)
	m.latestStatus[1] = forge.CommitStatus{Context: "merge-queue", Status: "pending", Description: landingClaimDescription}
	drive(e, 1)
	if got := fmt.Sprint(m.statuses); got != "[head-1:success]" {
		t.Fatalf("expected only the release, got %s", got)
	}
}

type unorderedPRs struct{ *mock }

func (m unorderedPRs) ListOpenPRs(context.Context, string, string, string) ([]forge.PullRequest, error) {
	return []forge.PullRequest{*m.prs[3], *m.prs[2], *m.prs[1], *m.prs[4]}, nil
}

func TestBatchCapLimitsAdmissionWork(t *testing.T) {
	m := newMock(-1, 1, 2, 3, 4)
	m.prs[4].Head.Sha = m.prs[1].Head.Sha
	m.prs[4].Base.Ref = "other"
	m.beforeAutomergeState = func(n int) {
		if n != 2 {
			t.Errorf("unexpected admission lookup for PR #%d", n)
		}
	}
	e := New(Config{Base: "main", MaxBatch: 1}, unorderedPRs{m}, m)
	if ready, err := e.readyNumbers(t.Context()); err != nil || fmt.Sprint(ready) != "[2]" {
		t.Fatalf("ready = %v, err = %v", ready, err)
	}
}
