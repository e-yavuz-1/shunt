package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type missingPRForge struct {
	*mock
	client *forge.Client
}

func (m missingPRForge) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	if base != "" {
		return nil, nil
	}
	return m.mock.ListOpenPRs(ctx, owner, repo, base)
}

func (m missingPRForge) GetPR(ctx context.Context, owner, repo string, n int) (forge.PullRequest, error) {
	if n == 1 {
		return m.client.GetPR(ctx, owner, repo, n)
	}
	return m.mock.GetPR(ctx, owner, repo, n)
}

func TestRetryConfirmsMissingPR(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	m := newMock(-1, 1, 2)
	fc := missingPRForge{m, forge.New(srv.URL, "token")}
	e := New(Config{Owner: "o", Repo: "r", Base: "main"}, fc, m)
	e.enqueue([]int{1, 2})
	m.listErr = forge.ErrUnavailable
	if _, err := e.startNext(t.Context()); !errors.Is(err, forge.ErrUnavailable) {
		t.Errorf("failed confirmation: %v", err)
	}
	m.listErr = nil
	m.prs[1].Base.Ref = "other"
	if _, err := e.startNext(t.Context()); err == nil || fmt.Sprint(e.pending) != "[[1 2]]" {
		t.Fatalf("dropped a listed PR: pending %v, err %v", e.pending, err)
	}
	m.prs[1].State = "closed"
	if _, err := e.startNext(t.Context()); err != nil || fmt.Sprint(m.staged) != "[[2]]" {
		t.Fatalf("missing PR blocked retry: staged %v, err %v", m.staged, err)
	}
}

func TestBlockedRetryLog(t *testing.T) {
	m := newMock(-1, 1)
	m.protection.RequiredApprovals = 1
	var logs strings.Builder
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	e := New(Config{Owner: "o", Repo: "r", Base: "main", Logger: logger}, m, m)
	if _, err := e.resolve(t.Context(), []int{1}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"event":"pr_blocked"`) || !strings.Contains(logs.String(), `"head_sha":"head-1"`) {
		t.Errorf("incomplete retry log: %s", logs.String())
	}
}

func TestRejectedRestoreRequiresFreshAdmission(t *testing.T) {
	m := newMock(-1, 1)
	m.failNativeMerge = 1
	now := time.Now()
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue"}, m, m)
	e.now = func() time.Time { return now }
	drive(e, 2)
	now = now.Add(nativeMergeTimeout + time.Second)
	m.scheduleRejected = true
	if err := e.Reconcile(t.Context()); err == nil {
		t.Fatal("expected restore rejection")
	}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 1 {
		t.Fatalf("staged after restore rejection: %v", m.staged)
	}
	m.scheduleRejected = false
	// An operator schedules the PR again after fixing the rejection.
	m.scheduleLive[1] = true
	m.automergeAt[1] = m.nextEventTime()
	m.failNativeMerge = 0
	drive(e, 3)
	if fmt.Sprint(m.merged) != "[1]" {
		t.Fatalf("merges after readmission: %v", m.merged)
	}
}

func TestRetargetedRetryAndRelease(t *testing.T) {
	for _, stage := range []bool{false, true} {
		m := newMock(-1, 1)
		e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue"}, m, m)
		e.enqueue([]int{1})
		if stage {
			drive(e, 1)
		}
		m.prs[1].Base.Ref = "stable"
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !stage && len(m.staged) > 0 || len(m.nativePending) > 0 || m.bounced[1] {
			t.Fatal("retargeted PR was processed under the old branch policy")
		}
	}
}

func TestConfirmMissingPRBeyondPageCap(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, `[{"number":1,"head":{"sha":"a"},"base":{"ref":"main"}}]`)
		case "2":
			fmt.Fprint(w, `[{"number":2,"head":{"sha":"b"},"base":{"ref":"main"}}]`)
		default:
			fmt.Fprint(w, "[]")
		}
	}))
	defer srv.Close()
	prs, err := forge.New(srv.URL, "token").ListOpenPRs(t.Context(), "o", "r", "main")
	if err != nil || len(prs) != 2 || prs[1].Number != 2 {
		t.Fatalf("incomplete confirmation: %v, %v", prs, err)
	}
}

func TestAdmissionReadsTimelineOnceThenRechecksBeforeStaging(t *testing.T) {
	m := newMock(-1, 1)
	reads := 0
	m.beforeAutomergeState = func(int) { reads++ }
	e := New(Config{Owner: "o", Repo: "r", Base: "main"}, m, m)
	ready, err := e.readyNumbers(t.Context())
	if err != nil || len(ready) != 1 || reads != 1 {
		t.Fatalf("ready=%v reads=%d err=%v", ready, reads, err)
	}
	m.automerge[1] = false
	e.enqueue(ready)
	if started, err := e.startNext(t.Context()); err != nil || started || reads != 2 || len(m.staged) != 0 {
		t.Fatalf("started=%v reads=%d err=%v", started, reads, err)
	}
}

func TestRetryRequiresPRIdentity(t *testing.T) {
	for _, field := range []string{"number", "head", "state", "base"} {
		t.Run(field, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			pr := *m.prs[1]
			switch field {
			case "number":
				m.prs[1].Number = 9
			case "head":
				m.prs[1].Head.Sha = ""
			case "state":
				m.prs[1].State = ""
			case "base":
				m.prs[1].Base.Ref = ""
			}
			e := New(Config{Base: "main"}, m, m)
			e.enqueue([]int{1, 2})
			if _, err := e.getPR(t.Context(), 1); err == nil {
				t.Error("accepted incomplete PR identity")
			}
			if _, err := e.startNext(t.Context()); err == nil || len(m.staged) != 0 || fmt.Sprint(e.pending) != "[[1 2]]" {
				t.Fatalf("pending=%v staged=%v err=%v", e.pending, m.staged, err)
			}
			e.bounceScheduled(t.Context(), &rejection{}, 1, pr.Head.Sha, "conflict", "error", "")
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

type wrongContext struct{ *mock }

func (wrongContext) LatestCommitStatus(context.Context, string, string, string, string) (forge.CommitStatus, bool, error) {
	return forge.CommitStatus{Context: "lint", Status: "success"}, true, nil
}

func TestRequiredCheckIdentity(t *testing.T) {
	m := newMock(-1, 1)
	m.protection.EnableStatusCheck = true
	m.protection.StatusCheckContexts = []string{"ci"}
	e := New(Config{Base: "main", StatusCtx: "queue"}, wrongContext{m}, m)
	if ready, err := e.readyNumbers(t.Context()); err != nil || len(ready) != 0 {
		t.Fatalf("wrong context: ready=%v err=%v", ready, err)
	}
}
