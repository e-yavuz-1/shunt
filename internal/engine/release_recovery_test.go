package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

var errResponseLost = errors.New("response lost")

type lostResponse struct{ *mock }

func (f lostResponse) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if err := f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target); err != nil {
		return err
	}
	if state == "success" {
		return errResponseLost
	}
	return nil
}

func TestLostMergeResponse(t *testing.T) {
	for _, durable := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		e := traceEngine(m, 4)
		e.cfg.Policy.VerifyMergeTrees = true
		if !durable {
			e.cfg.Checkpoint = nil
		}
		e.fc, e.st = lostResponse{m}, &treeStager{mock: m, mode: "different"}
		drive(t, e, 1)
		if err := e.Reconcile(t.Context()); err == nil || m.nativePending[1] == "" {
			t.Fatal("expected ambiguous delivery", err)
		}
		m.advanceNative()
		drive(t, e, 3)
		if !strings.Contains(e.treeHold, "merge_tree_mismatch") || len(m.staged) != 1 || len(m.merged) != 1 {
			t.Fatalf("durable=%t hold=%q staged=%v merged=%v", durable, e.treeHold, m.staged, m.merged)
		}
	}
}

func TestLostResponseWithoutTreeVerification(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		e := traceEngine(m, 4)
		e.fc = lostResponse{m}
		drive(t, e, 1)
		if err := e.Reconcile(t.Context()); err == nil || m.nativePending[1] == "" {
			t.Fatal("expected ambiguous delivery", err)
		}
		if replaced {
			status := m.latestStatus(1)
			status.TargetURL = e.commitURL("other")
			m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
		}
		m.advanceNative()
		e.fc = m
		drive(t, e, 4)
		first := e.history.Attempts[0].Members[0]
		if replaced {
			if first.MergedSHA != "" || e.treeHold != "" {
				t.Fatal("unrelated evidence confirmed a merge or enabled tree verification")
			}
			continue
		}
		if first.MergedSHA != "merge-1" || len(m.staged) != 1 || len(m.merged) != 2 {
			t.Fatalf("lost release: first=%+v staged=%v merged=%v", first, m.staged, m.merged)
		}
	}
}

func TestHoldLaterLeafDuringNativeMerge(t *testing.T) {
	e, m := readyPrefix()
	m.beforeGetPR = nil
	_, s, q := holdEngine(t, 0, m)
	e.cfg.Policy.Holds, e.cfg.Policy.VerifyMergeTrees = s, true
	e.st = &treeStager{mock: m, mode: "different"}
	a := e.trees["run"].held[0].batch
	a.stagingSHA = "stage"
	drive(t, e, 1)
	if a.releasedPR != 1 || !m.prs[1].Merged {
		t.Fatal("expected an unconfirmed native merge")
	}
	if _, err := s.Apply(q, "operator", hold.Command{Action: "hold", ID: "pause", Scope: "pr", PR: 3, Reason: "inspect"}); err != nil {
		t.Fatal(err)
	}
	drive(t, e, 2)
	if !strings.Contains(e.treeHold, "merge_tree_mismatch") || len(m.staged) != 0 {
		t.Fatalf("hold=%q staged=%v", e.treeHold, m.staged)
	}
}

func TestOldSuccessCannotProveDelivery(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 4)
	e.cfg.Policy.VerifyMergeTrees = true
	drive(t, e, 1)
	snap := e.snapshot()
	snap.Active[0].ReleaseTree = "expected"
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: e.cfg.StatusCtx, Status: "success", Description: landingSuccessDescription, CreatedAt: time.Now().Add(-time.Hour)}}
	if err := e.applySnapshot(t.Context(), snap); err != nil || len(e.active) != 1 || e.active[0].releasedPR != 0 {
		t.Fatal("old status treated as delivery", err)
	}
}

// Vary the fault boundary while keeping the sequence reproducible.
func TestReleaseFaultSequence(t *testing.T) {
	for _, seed := range []uint64{17, 83} {
		for _, verify := range []bool{true, false} {
			for _, bad := range []int{-1, 2} {
				t.Run(fmt.Sprintf("seed=%d/verify=%t/bad=%d", seed, verify, bad), func(t *testing.T) {
					releaseFaultSequence(t, seed, verify, bad)
				})
			}
		}
	}
}

func releaseFaultSequence(t *testing.T, seed uint64, verify bool, bad int) {
	rng := rand.New(rand.NewPCG(seed, 42))
	for trial := range 100 {
		m := newMock(bad, 1, 2)
		store := &retryCheckpoint{}
		cfg := traceEngine(m, 4).cfg
		cfg.Checkpoint, cfg.Policy.VerifyMergeTrees = store, verify
		st := &treeStager{mock: m}
		if trial%2 == 0 {
			st.mode = "different"
		}
		f := lostResponse{m}
		e := New(cfg, f, st)
		drive(t, e, 1)
		wantStages := "[[1 2]]"
		for tick := range 20 {
			if tick < 10 {
				switch rng.IntN(5) {
				case 0:
					m.runStatusErr = forge.ErrUnavailable
				case 1:
					m.getPRErrors[1+rng.IntN(2)]++
				case 2:
					store.fail = true
				case 3:
					e = New(cfg, f, st)
				}
			}
			// An unrecorded merge invalidates the saved pass. Only an
			// unreleased suffix can be staged again after that restart.
			stale := !verify && bad < 0 && !e.checkpointLoaded && m.prs[1].Merged &&
				store.saved != nil && len(store.saved.Active) == 1 && store.saved.Active[0].ReleasedPR == 0 &&
				len(store.saved.Active[0].PRs) == 2
			if stale && !m.prs[2].Merged && m.nativePending[2] == "" {
				wantStages = "[[1 2] [2]]"
			}
			if err := e.Reconcile(t.Context()); err != nil && !errors.Is(err, errResponseLost) &&
				!(stale && m.nativePending[2] != "" && strings.Contains(err.Error(), "waiting for native merge of PR #2 before discarding stale work")) &&
				!errors.Is(err, forge.ErrUnavailable) && !strings.Contains(err.Error(), "get PR #") &&
				!(store.fail && strings.Contains(err.Error(), "offline")) {
				t.Fatalf("trial %d tick %d: %v", trial, tick, err)
			}
			m.runStatusErr, store.fail = nil, false
			if tick >= 10 || rng.IntN(2) == 0 {
				m.advanceNative()
			}
		}
		mismatch := strings.Contains(e.treeHold, "merge_tree_mismatch")
		wantMismatch := verify && trial%2 == 0
		wantMerged := "[1 2]"
		if wantMismatch || bad > 0 {
			wantMerged = "[1]"
		}
		if mismatch != wantMismatch || fmt.Sprint(m.merged) != wantMerged ||
			bad < 0 && fmt.Sprint(m.staged) != wantStages || bad > 0 && m.latestStatus(bad).Status == "success" {
			t.Fatalf("trial %d: hold=%q stages=%v merged=%v statuses=%v", trial, e.treeHold, m.staged, m.merged, m.statuses)
		}
	}
}

type delayedDelivery struct {
	lostResponse
	hide bool
}

func (f *delayedDelivery) LatestCommitStatus(ctx context.Context, owner, repo, sha, name string) (forge.CommitStatus, bool, error) {
	if f.hide {
		f.hide = false
		return forge.CommitStatus{}, false, nil
	}
	return f.mock.LatestCommitStatus(ctx, owner, repo, sha, name)
}

func (f *delayedDelivery) GetPR(ctx context.Context, owner, repo string, n int) (forge.PullRequest, error) {
	pr, err := f.mock.GetPR(ctx, owner, repo, n)
	if !f.hide && f.nativePending[n] != "" {
		f.advanceNative()
	}
	return pr, err
}

func TestDelayedDeliveryBeforeBaseRead(t *testing.T) {
	for _, restart := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		cfg := traceEngine(m, 4).cfg
		cfg.Policy.VerifyMergeTrees = true
		f := &delayedDelivery{lostResponse{m}, false}
		st := &treeStager{mock: m, mode: "different"}
		e := New(cfg, f, st)
		drive(t, e, 1)
		if err := e.Reconcile(t.Context()); !errors.Is(err, errResponseLost) {
			t.Fatalf("expected lost response: %v", err)
		}
		if len(m.nativePending) != 1 {
			t.Fatal("expected lost response")
		}
		f.hide = true
		if restart {
			e = New(cfg, f, st)
			if err := e.Reconcile(t.Context()); err == nil || !strings.Contains(err.Error(), "waiting for native merge of PR #1") {
				t.Fatalf("expected pending delivery on restore: %v", err)
			}
		}
		drive(t, e, 4)
		if !strings.Contains(e.treeHold, "merge_tree_mismatch") || len(m.staged) != 1 {
			t.Errorf("restart=%t hold=%q stages=%v", restart, e.treeHold, m.staged)
		}
	}
}

func TestStaleSuffixDoesNotDisableMergeTimeout(t *testing.T) {
	m := newMock(-1, 1, 2)
	cfg := traceEngine(m, 4).cfg
	cfg.Policy.VerifyMergeTrees = true
	st := &treeStager{mock: m}
	e := New(cfg, treeForge{m}, st)
	drive(t, e, 2)
	if m.nativePending[1] == "" {
		t.Fatal("expected first release")
	}
	m.prs[2].Head.Sha = "changed"
	m.runStatus = "running" // A fresh test must not authorize the old release.
	e = New(cfg, treeForge{m}, st)
	e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
	drive(t, e, 2)
	if !e.checkpointLoaded || len(m.staged) != 2 || m.latestStatus(1).Status == "success" || m.nativePending[2] != "" {
		t.Fatal("stale suffix blocked timeout recovery", m.statuses)
	}
}

func TestTreeHoldServicesControlsAndCapacity(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	if ok, err := s.Capacity(q, "completed", "", map[string]bool{}, time.Now().Add(-time.Hour)); !ok || err != nil {
		t.Fatal(ok, err)
	}
	calls := 0
	s.Dispatch = func(context.Context, hold.Queue, func()) error {
		calls++
		return nil
	}
	e.treeHold = "unverified"
	drive(t, e, 2)
	if calls != 2 || len(m.staged) != 0 || len(m.merged) != 0 {
		t.Errorf("dispatch=%d staged=%v merged=%v", calls, m.staged, m.merged)
	}
	q.Repo = "other"
	if ok, err := s.Capacity(q, "new", "", map[string]bool{}, time.Now()); !ok || err != nil {
		t.Fatal("completed slot stranded", err)
	}
}

func TestBusyGateWithoutCapacityLimit(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.GateTimeout = time.Minute
	m.runStatus = "running"
	drive(t, e, 1)
	e.now = func() time.Time { return time.Now().Add(time.Hour) }
	drive(t, e, 1)
	if len(m.staged) != 1 {
		t.Fatal("duplicate test before cancellation", m.staged)
	}
}

func TestUnreadableGateKeepsBusySlot(t *testing.T) {
	m := newMock(-1, 1)
	e, s, _ := holdEngine(t, 0, m)
	s.MaxTests = 1
	e.cfg.GateTimeout = time.Minute
	m.runStatus = "running"
	drive(t, e, 1)
	e.now = func() time.Time { return time.Now().Add(time.Hour) }
	m.runStatusErr = forge.ErrUnavailable
	drive(t, e, 1)
	m.runStatusErr = nil
	drive(t, e, 2)
	if len(m.staged) != 1 {
		t.Fatal("duplicated busy workflow", m.staged)
	}
}

func TestUncertainReleaseDispatch(t *testing.T) {
	m := newMock(-1, 1)
	e, s, _ := holdEngine(t, 0, m)
	drive(t, e, 1)
	e.uncertain = e.active[0]
	e.uncertain.releasedAt = e.now()
	calls := 0
	s.Dispatch = func(context.Context, hold.Queue, func()) error {
		calls++
		return nil
	}
	drive(t, e, 2)
	if calls != 2 || len(m.staged) != 1 || len(m.merged) != 0 {
		t.Fatalf("dispatch=%d staged=%v merged=%v", calls, m.staged, m.merged)
	}
}

func TestReleaseTimestampPrecision(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.InstanceURL = "https://forge.example.org/git"
	drive(t, e, 1)
	stage := e.active[0].stagingSHA
	for _, target := range []string{"", stage} {
		finish, err := s.BeginRelease(q, 1, m.prs[1].Head.Sha, target)
		if err != nil || finish == nil {
			t.Fatal("missing reservation", err)
		}
		state, err := s.ReadOwned(q)
		if err != nil || state.Release == nil {
			t.Fatal("missing reservation", err)
		}
		status := forge.CommitStatus{
			Context: e.cfg.StatusCtx, Status: "success", Description: landingSuccessDescription,
			CreatedAt: state.Release.At.Truncate(time.Second), TargetURL: e.commitURL(stage),
		}
		m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
		if target == "" {
			// A legacy reservation cannot disambiguate writes in the same second.
			if !errors.Is(e.refreshHolds(t.Context()), hold.ErrConflict) || finish() != nil {
				t.Fatal("legacy reservation lost timestamp protection")
			}
			continue
		}
		e.cfg.InstanceURL += "/" // The configured slash must not change the release identity.
		other := status
		other.TargetURL = e.commitURL("other")
		m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{other}
		if !errors.Is(e.refreshHolds(t.Context()), hold.ErrConflict) {
			t.Fatal("accepted a different staging commit")
		}
		m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
		if err := e.refreshHolds(t.Context()); err != nil {
			t.Fatal("same-second delivery remains blocked", err)
		}
	}
}
