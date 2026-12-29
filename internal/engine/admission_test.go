package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestRetryRequiresPRIdentity(t *testing.T) {
	for _, field := range []string{"number", "head", "base"} {
		t.Run(field, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			pr := *m.prs[1]
			switch field {
			case "number":
				m.prs[1].Number = 9
			case "head":
				m.prs[1].Head.Sha = ""
			case "base":
				m.prs[1].Base.Ref = ""
			}
			e := New(Config{Base: "main"}, m, m)
			e.enqueue([]int{1, 2})
			if _, err := e.startNext(t.Context()); err == nil || len(m.staged) != 0 || fmt.Sprint(e.pending) != "[[1 2]]" {
				t.Fatalf("pending=%v staged=%v err=%v", e.pending, m.staged, err)
			}
			New(Config{Base: "main"}, m, m).bounce(t.Context(), "", 1, pr.Head.Sha, "conflict", "error", "")
			if !m.scheduleLive[1] || len(m.statuses) != 0 {
				t.Fatal("rejected a PR without verifying its identity")
			}
			m.prs[1] = &pr
			if _, err := e.startNext(t.Context()); err != nil || fmt.Sprint(m.staged) != "[[1 2]]" {
				t.Fatalf("retry staged=%v err=%v", m.staged, err)
			}
		})
	}
}

type missingPR struct{ *mock }

func (m missingPR) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	if base != "" {
		return nil, nil
	}
	return m.mock.ListOpenPRs(ctx, owner, repo, base)
}

func (m missingPR) GetPR(ctx context.Context, owner, repo string, n int) (forge.PullRequest, error) {
	if n == 1 {
		return forge.PullRequest{}, forge.ErrNotFound
	}
	return m.mock.GetPR(ctx, owner, repo, n)
}

func TestConfirmMissingRetryAcrossBranches(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.prs[1].Base.Ref = "other"
	e := New(Config{Base: "main"}, missingPR{m}, m)
	e.enqueue([]int{1, 2})
	if _, err := e.startNext(t.Context()); err == nil || len(m.staged) != 0 {
		t.Fatal("discarded a listed PR after an incomplete read")
	}
	m.prs[1].State = "closed"
	if _, err := e.startNext(t.Context()); err != nil || fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatalf("retry staged=%v err=%v", m.staged, err)
	}
}

func TestRequiredCheckIdentity(t *testing.T) {
	m := newMock(-1, 1)
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"ci"}}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "lint", Status: "success"}}
	e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
	if ready, err := e.readyPRs(t.Context(), e.logger); err != nil || len(ready) != 0 {
		t.Fatalf("wrong context: ready=%v err=%v", ready, err)
	}
}
