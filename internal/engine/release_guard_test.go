package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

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

type shareDuringReview struct{ *mock }

func (m shareDuringReview) ProtectedBranch(ctx context.Context, owner, repo, base string) (forge.BranchProtection, error) {
	if m.latestStatus[1].Description == landingClaimDescription && m.prs[2] == nil {
		m.addPR(2)
		m.prs[2].Head.Sha = m.prs[1].Head.Sha
		m.prs[2].Base.Ref = "other"
	}
	return m.mock.ProtectedBranch(ctx, owner, repo, base)
}

func TestSharedHeadDuringFinalAdmission(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "merge-queue"}, shareDuringReview{m}, m)
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if m.prs[2] == nil || m.latestStatus[1].Status != "pending" || len(m.nativePending) != 0 {
		t.Fatalf("PRs %v, statuses %v, merged %v", m.prs, m.statuses, m.merged)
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

func TestSharedHeadDuringRecovery(t *testing.T) {
	for _, mode := range []string{"unscheduled", "timeout", "changed"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			e := New(Config{Base: "main", StatusCtx: "merge-queue"}, m, m)
			drive(e, 1)
			m.addPR(2)
			m.prs[2].Base.Ref = "other"
			m.prs[2].Head.Sha = m.prs[1].Head.Sha
			switch mode {
			case "timeout":
				m.latestStatus[1] = forge.CommitStatus{Context: "merge-queue", Status: "success", Description: landingSuccessDescription, CreatedAt: time.Now().Add(-2 * nativeMergeTimeout)}
				m.latestStatus[2] = m.latestStatus[1]
			case "unscheduled":
				m.automerge[1] = false
			case "changed":
				e.active[0].outcome = "success"
				m.prs[1].Head.Sha = "new"
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, status := range m.statuses {
				if status != "new:error" {
					t.Fatalf("wrote shared status %q", status)
				}
			}
		})
	}
}

func TestBounceRetriesVerificationWithoutRestaging(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StatusCtx: "merge-queue"}, m, m)
	drive(e, 1)
	m.listErr = errors.New("unavailable")
	if err := e.Reconcile(t.Context()); !errors.Is(err, m.listErr) {
		t.Fatalf("verification error = %v", err)
	}
	m.listErr = nil
	drive(e, 1)
	if !m.bounced[1] || len(m.staged) != 1 {
		t.Fatalf("bounced %v, staged %v", m.bounced, m.staged)
	}
}

type movedBase struct{ *mock }

func (movedBase) BranchHead(context.Context, string, string, string) (string, error) {
	return "advanced", nil
}

func TestDiscardSupersededFailure(t *testing.T) {
	for _, mode := range []string{"base", "running", "success"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(1, 1)
			e := New(Config{Base: "main", StatusCtx: "merge-queue"}, movedBase{m}, m)
			drive(e, 1)
			if mode == "base" {
				e.active[0].baseSHA = "original"
			} else {
				m.beforeRunURL = func(string) { m.runStatus = mode }
			}
			drive(e, 1)
			if m.bounced[1] || !m.scheduleLive[1] {
				t.Fatal("rejected superseded failure")
			}
			if mode == "base" && len(e.pending) == 0 {
				t.Fatal("missing fresh test on updated base")
			}
		})
	}
}

type flakyCancel struct {
	*mock
	err error
}

func (m *flakyCancel) CancelAutomerge(ctx context.Context, owner, repo string, n int) (bool, error) {
	if m.err != nil {
		return false, m.err
	}
	return m.mock.CancelAutomerge(ctx, owner, repo, n)
}

func TestRetryFailedCancellation(t *testing.T) {
	m := &flakyCancel{newMock(1, 1), errors.New("cancel unavailable")}
	e := New(Config{Base: "main", StatusCtx: "merge-queue"}, m, m)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); !errors.Is(err, m.err) || m.bounced[1] {
		t.Fatalf("cancel err = %v, bounced %v", err, m.bounced)
	}
	m.err = nil
	drive(e, 1)
	if !m.bounced[1] || m.scheduleLive[1] || len(m.staged) != 1 {
		t.Fatalf("bounced %v, scheduled %v, staged %v", m.bounced, m.scheduleLive, m.staged)
	}
}

func TestSinglePRLandingStopLog(t *testing.T) {
	for _, reason := range []string{"ambiguous head", "unexpected merge"} {
		m := newMock(-1, 1)
		var logs strings.Builder
		e := New(Config{Base: "main", Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, m, m)
		drive(e, 1)
		if reason == "ambiguous head" {
			m.addPR(2)
			m.prs[2].Head.Sha = m.prs[1].Head.Sha
		} else {
			m.prs[1].Merged = true
		}
		drive(e, 1)
		for _, field := range []string{`"event":"landing_stopped"`, `"pr":1`, `"head_sha":"head-1"`, `"reason":"` + reason + `"`} {
			if !strings.Contains(logs.String(), field) {
				t.Fatalf("missing %s in %s", field, logs.String())
			}
		}
	}
}
