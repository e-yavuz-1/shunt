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

type releaseFault struct {
	*mock
	onScan      func()
	loseSuccess bool
	failRevoke  bool
}

func (f *releaseFault) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	if f.onScan != nil && f.latestStatus[1].Description == landingClaimDescription {
		f.onScan()
		f.onScan = nil
	}
	return f.mock.ListOpenPRs(ctx, owner, repo, base)
}

func (f *releaseFault) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if f.failRevoke && state != "success" {
		return errors.New("revocation unavailable")
	}
	if err := f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target); err != nil {
		return err
	}
	if f.loseSuccess && state == "success" {
		f.loseSuccess = false
		return errors.New("lost response")
	}
	return nil
}

type shareOnWithdrawal struct{ *mock }

func (f shareOnWithdrawal) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if sha == "head-1" && state == "error" {
		f.addPR(2)
		f.prs[2].Head.Sha, f.prs[2].Base.Ref = "new", "other"
	}
	return f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target)
}

func TestNewHeadSharedDuringWithdrawal(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue"}, shareOnWithdrawal{m}, m)
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	m.prs[1].Head.Sha = "new"
	if err := e.Reconcile(t.Context()); err != nil || m.prs[2] == nil || len(m.statuses) != 3 || m.statuses[2] != "head-1:error" {
		t.Fatalf("statuses=%v err=%v", m.statuses, err)
	}
}

func (m *mock) changeReleasedHead(head string) {
	// The mock indexes statuses by PR. Keep a closed PR on the old
	// SHA so its status remains readable without an open owner.
	m.addPR(2)
	m.prs[2].State, m.prs[2].Head.Sha = "closed", m.prs[1].Head.Sha
	m.latestStatus[2] = m.latestStatus[1]
	m.prs[1].Head.Sha = head
	delete(m.latestStatus, 1)
}

func TestHeadChangeBeforeReleasePreservesLateGrant(t *testing.T) {
	m := newMock(-1, 1, 3)
	f := &timeoutWriter{mock: m}
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, m)
	drive(e, 1)
	grant := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription}
	m.beforeGetPR = func(n int) {
		if n == 1 && e.active[0].outcome == "success" {
			m.beforeGetPR = nil
			m.latestStatus[1] = grant
			m.changeReleasedHead("new")
		}
	}
	if err := e.Reconcile(t.Context()); err != nil || m.latestStatus[2] != grant || len(e.active) != 0 || len(m.nativePending) != 0 {
		t.Fatalf("late release on the old head: %v %v", err, m.statuses)
	}
	drive(e, 1)
	if len(e.active) != 1 || e.active[0].prs[0].Head.Sha != "new" || len(e.active[0].prs) != 2 {
		t.Fatalf("expected both heads restaged: %v", m.staged)
	}
}

func TestHeadChangePreservesOtherReleases(t *testing.T) {
	for _, tc := range []struct {
		name   string
		pr     int
		target string
	}{
		{"old foreign", 2, "other-stage"},
		{"old unidentified", 2, ""},
		{"new foreign", 1, "other-stage"},
		{"new unidentified", 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMock(-1, 1)
			e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
			for range 2 {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			grant := m.latestStatus[1]
			if grant.Status != "success" || grant.TargetURL == "" {
				t.Fatal("expected an identified release")
			}
			m.changeReleasedHead("new")
			grant.ID++
			grant.TargetURL = tc.target
			m.latestStatus[tc.pr] = grant

			err := e.Reconcile(t.Context())
			if m.latestStatus[tc.pr] != grant {
				t.Fatalf("overwrote release: %v", m.statuses)
			}
			if tc.pr == 2 && tc.target == "" {
				if err == nil || len(e.active) != 1 {
					t.Fatal("lost track of unidentified release on tested head")
				}
				return
			}
			if err != nil || len(e.active) != 0 || len(e.pending) != 1 {
				t.Fatalf("did not requeue changed PR: err=%v pending=%v", err, e.pending)
			}
			if tc.pr == 1 && m.latestStatus[2].Status != "error" {
				t.Fatal("did not withdraw original release")
			}
		})
	}
}

func TestReleaseChangedDuringFinalScan(t *testing.T) {
	for _, change := range []string{"withdrawn", "replaced", "rerun"} {
		t.Run(change, func(t *testing.T) {
			f := &releaseFault{mock: newMock(-1, 1)}
			e := New(Config{Base: "main", StatusCtx: "queue"}, f, f.mock)
			drive(e, 1)
			f.onScan = func() {
				switch change {
				case "withdrawn":
					f.automerge[1], f.scheduleLive[1] = false, false
				case "replaced":
					f.automergeAt[1] = f.nextEventTime()
				case "rerun":
					f.runStatus = "failure"
				}
			}
			if err := e.Reconcile(t.Context()); err != nil || f.onScan != nil || f.latestStatus[1].Status == "success" || len(f.nativePending) != 0 {
				t.Fatalf("scan=%t statuses=%v pending=%v err=%v", f.onScan == nil, f.statuses, f.nativePending, err)
			}
		})
	}
}

func TestLostReleaseResponseThenSharedHead(t *testing.T) {
	f := &releaseFault{mock: newMock(-1, 1), loseSuccess: true}
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, f.mock)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); err == nil || f.latestStatus[1].Status != "success" {
		t.Fatalf("expected ambiguous release: %v %v", err, f.statuses)
	}
	f.addPR(2)
	f.prs[2].Head.Sha, f.prs[2].Base.Ref = f.prs[1].Head.Sha, "other"
	f.latestStatus[2] = f.latestStatus[1]
	if err := e.Reconcile(t.Context()); err != nil || f.latestStatus[2].Status == "success" {
		t.Fatalf("inherited release after response loss: %v %v", err, f.statuses)
	}
}

func TestClosedAfterLostReleaseResponse(t *testing.T) {
	f := &releaseFault{mock: newMock(-1, 1), loseSuccess: true}
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, f.mock)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); err == nil || f.latestStatus[1].Status != "success" {
		t.Fatal("expected lost success response")
	}
	f.prs[1].State = "closed"
	f.failRevoke = true
	if err := e.Reconcile(t.Context()); err == nil || len(e.active) != 1 {
		t.Fatal("dropped a closed PR with an outstanding release")
	}
	f.failRevoke = false
	if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 0 || f.latestStatus[1].Status != "pending" {
		t.Fatalf("release not revoked: %v %v", err, f.statuses)
	}
}

func TestCancelledReleaseNeedsIdentity(t *testing.T) {
	f := &releaseFault{mock: newMock(-1, 1)}
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, f.mock)
	drive(e, 2)
	owned := f.latestStatus[1]
	if owned.Status != "success" || owned.TargetURL == "" {
		t.Fatal("missing release")
	}
	f.automerge[1], f.scheduleLive[1] = false, false
	status := owned
	status.TargetURL = ""
	f.latestStatus[1] = status
	writes := len(f.statuses)
	if err := e.Reconcile(t.Context()); err == nil || len(e.active) != 1 || len(f.statuses) != writes {
		t.Fatalf("forgot or overwrote unidentified success: %v %v", err, f.statuses)
	}
	status.TargetURL = "another-attempt"
	f.latestStatus[1] = status
	if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 0 || len(f.statuses) != writes {
		t.Fatalf("did not preserve foreign success: %v %v", err, f.statuses)
	}
}

func TestSharedHeadDuringReleaseGate(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
	drive(e, 1)
	m.beforeRunStatus = func(string) {
		if m.latestStatus[1].Description == landingClaimDescription && m.prs[2] == nil {
			m.addPR(2)
			m.prs[2].Head.Sha = m.prs[1].Head.Sha
			m.prs[2].Base.Ref = "other"
		}
	}
	if err := e.Reconcile(t.Context()); err != nil || m.prs[2] == nil || len(m.nativePending) != 0 || m.latestStatus[1].Status != "pending" {
		t.Fatalf("shared release: %v %v", err, m.statuses)
	}
}

func TestCancelledReleaseRetriesRevocation(t *testing.T) {
	f := &releaseFault{mock: newMock(-1, 1)}
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, f.mock)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); err != nil || f.latestStatus[1].Status != "success" {
		t.Fatalf("missing release: %v %v", err, f.statuses)
	}
	f.automerge[1], f.scheduleLive[1], f.failRevoke = false, false, true
	if err := e.Reconcile(t.Context()); err == nil || len(e.active) != 1 {
		t.Fatalf("lost outstanding release: %v active=%d", err, len(e.active))
	}
	f.failRevoke = false
	if err := e.Reconcile(t.Context()); err != nil || f.latestStatus[1].Status == "success" || len(e.active) != 0 {
		t.Fatalf("revocation retry: %v active=%d statuses=%v", err, len(e.active), f.statuses)
	}
}

func TestSharedHeadDuringAdmission(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", MaxBatch: 2}, m, m)
	m.beforeGetPR = func(n int) {
		if n == 2 {
			m.prs[2].Head.Sha = m.prs[1].Head.Sha
		}
	}
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 0 || m.listCalls != 1 {
		t.Fatalf("staged=%v listings=%d err=%v", m.staged, m.listCalls, err)
	}
}

func TestLateGrantSurvivesRejection(t *testing.T) {
	for _, mode := range []string{"cancelled", "failed", "during schedule read", "without target"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
			drive(e, 1)
			if mode == "cancelled" {
				m.automerge[1], m.scheduleLive[1] = false, false
			} else {
				m.runStatus = "failure"
			}
			grant := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: "other-stage"}
			if mode == "without target" {
				e.fc = &timeoutWriter{mock: m}
				grant.TargetURL = ""
			}
			if mode == "during schedule read" {
				m.beforeAutomergeState = func(int) {
					m.beforeAutomergeState = nil
					m.latestStatus[1] = grant
				}
			} else {
				m.latestStatus[1] = grant
			}
			if err := e.Reconcile(t.Context()); err != nil || m.latestStatus[1] != grant || m.bounced[1] || len(e.active) != 0 || m.scheduleLive[1] != (mode != "cancelled") {
				t.Fatalf("err=%v statuses=%v bounced=%v active=%d", err, m.statuses, m.bounced, len(e.active))
			}
		})
	}
}

func TestLateGrantDoesNotBlockOtherPRs(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StatusCtx: "queue", MaxBatch: 1}, m, m)
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 || m.staged[0][0] != 1 {
		t.Fatalf("first batch=%v err=%v", m.staged, err)
	}
	grant := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: "other-stage"}
	m.latestStatus[1] = grant
	for range 4 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if m.latestStatus[1] != grant || m.latestStatus[2].Status != "success" {
		t.Fatalf("expected only PR 2 to be released, got %v", m.statuses)
	}
}

type mergeParentForge struct {
	movedBase
	client *forge.Client
}

func (f mergeParentForge) GetPR(ctx context.Context, owner, repo string, n int) (forge.PullRequest, error) {
	if n == 1 {
		return f.client.GetPR(ctx, owner, repo, n)
	}
	return f.mock.GetPR(ctx, owner, repo, n)
}

func TestMergeParentReadFailure(t *testing.T) {
	var logs strings.Builder
	m := newMock(-1, 1, 2)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue",
		Logger: slog.New(slog.NewJSONHandler(&logs, nil))}, m, m)
	drive(e, 2)
	if !m.prs[1].Merged || len(e.active) != 1 || e.active[0].releasedPR != 1 {
		t.Fatal("expected a released prefix")
	}
	a := e.active[0]
	a.baseSHA = "base"
	deadline := a.releasedAt.Add(nativeMergeTimeout)
	m.addPR(3)
	m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
	m.latestStatus[3] = m.latestStatus[1]

	for _, tc := range []struct {
		status int
		body   string
		want   string
	}{
		{http.StatusForbidden, "denied", "http 403"},
		{http.StatusOK, `{"sha":"advanced","parents":[{"sha":"base"},{"sha":false}]}`, "*json.UnmarshalTypeError"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v1/repos/o/r/pulls/1":
				fmt.Fprint(w, `{"number":1,"state":"closed","merged":true,"merge_commit_sha":"advanced","head":{"sha":"head-1"},"base":{"ref":"main"}}`)
			case "/api/v1/repos/o/r/git/commits/advanced":
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			default:
				http.NotFound(w, r)
			}
		}))
		e.fc = mergeParentForge{movedBase{m}, forge.New(srv.URL, "")}
		logs.Reset()
		err := e.Reconcile(t.Context())
		srv.Close()
		if err != nil || len(m.nativePending) != 0 || m.latestStatus[3].Status != "pending" {
			t.Fatalf("shared release during %s: %v, %v", tc.want, m.statuses, err)
		}
		if !strings.Contains(logs.String(), tc.want) {
			t.Fatalf("missing %s diagnostic: %s", tc.want, logs.String())
		}
		if tc.status == http.StatusForbidden {
			if len(e.active) != 1 || e.active[0] != a {
				t.Fatal("lost batch before the deadline")
			}
			e.now = func() time.Time { return deadline }
		}
	}
	if len(e.active) != 0 || len(e.pending) != 1 || len(e.pending[0]) != 1 || e.pending[0][0] != 2 {
		t.Fatalf("expected only the unverified suffix to be requeued, got %v", e.pending)
	}
}

func TestWaitForMergeParent(t *testing.T) {
	for _, mode := range []string{"visible later", "timeout", "shared"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
			drive(e, 2)
			if !m.prs[1].Merged || len(e.active) != 1 || e.active[0].releasedPR != 1 {
				t.Fatal("expected a released prefix")
			}
			e.fc = movedBase{m}
			a := e.active[0]
			a.baseSHA = "base"
			m.prs[1].MergeCommitSHA = "advanced"
			if mode == "shared" {
				m.addPR(3)
				m.prs[3].Base.Ref, m.prs[3].Head.Sha = "other", m.prs[1].Head.Sha
				m.latestStatus[3] = m.latestStatus[1]
			}
			if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 1 || e.active[0] != a || len(m.nativePending) != 0 {
				t.Fatalf("lost or advanced an unverified batch: %v, %v", m.statuses, err)
			}
			if mode == "shared" && m.latestStatus[3].Status != "pending" {
				t.Fatal("another PR inherited the release")
			}
			if mode == "timeout" {
				e.now = func() time.Time { return a.releasedAt.Add(nativeMergeTimeout) }
			} else {
				m.prs[1].MergeParentSHA = "base"
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if mode == "timeout" {
				if len(e.active) != 0 || len(e.pending) != 1 || len(e.pending[0]) != 1 || e.pending[0][0] != 2 || len(m.nativePending) != 0 {
					t.Fatalf("unverified suffix: %v, %v", e.pending, m.statuses)
				}
			} else if m.nativePending[2] == "" || len(m.staged) != 1 {
				t.Fatalf("verified suffix did not continue: %v, %v", m.staged, m.statuses)
			}
		})
	}
}
