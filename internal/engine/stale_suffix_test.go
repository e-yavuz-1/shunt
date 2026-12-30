package engine

import (
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestDetachedReleaseScan(t *testing.T) {
	for _, mode := range []string{"moved", "closed", "retargeted", "shared", "foreign", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := traceEngine(m, 4).cfg
			cfg.Policy.RejectBouncedHeads, cfg.Policy.VerifyMergeTrees = true, true
			f, st := treeForge{m}, &treeStager{mock: m}
			drive(t, New(cfg, f, st), 2)
			sha := m.prs[1].Head.Sha
			if m.nativePending[1] == "" || m.latestStatus(1).Status != "success" {
				t.Fatal("expected a pending native merge")
			}
			want := "error"
			switch mode {
			case "closed":
				m.prs[1].State = "closed"
			case "retargeted":
				m.prs[1].Base.Ref = "other"
			default:
				m.prs[1].Head.Sha = "replacement"
			}
			if mode == "shared" || mode == "foreign" {
				m.addPR(2)
				m.prs[2].Head.Sha, m.prs[2].Base.Ref = sha, "other"
				want = "pending"
				if mode == "foreign" {
					m.prStatuses[sha][0].TargetURL += "/other"
					want = "success"
				}
			}
			if mode == "unavailable" {
				m.listErr, want = forge.ErrUnavailable, "success"
			}
			m.listCalls = 0
			err := New(cfg, f, st).loadCheckpoint(t.Context())
			if (err != nil) != (mode == "unavailable") || m.listCalls != 1 || m.prStatuses[sha][0].Status != want || len(m.prStatuses["replacement"]) != 0 {
				t.Fatalf("scans=%d old=%v new=%v err=%v", m.listCalls, m.prStatuses[sha], m.prStatuses["replacement"], err)
			}
		})
	}
}

func TestRecoverStaleSuffix(t *testing.T) {
	for _, mode := range []string{"withdrawn", "unsent", "replaced", "shared", "merged", "wrong parent"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			cfg := traceEngine(m, 4).cfg
			_, cfg.Policy.Holds, _ = holdEngine(t, 0, m)
			cfg.Policy.VerifyMergeTrees = true
			store := cfg.Checkpoint.(*memoryCheckpointStore)
			f := &releaseForge{treeForge: treeForge{m}, store: store}
			st := &treeStager{mock: m}
			drive(t, New(cfg, f, st), 2)
			if f.at == nil || m.nativePending[1] == "" {
				t.Fatal("missing release")
			}
			if mode == "withdrawn" {
				m.automerge[1], m.scheduleLive[1] = false, false
			} else {
				m.prs[2].Head.Sha = "changed"
			}
			switch mode {
			case "withdrawn":
			case "unsent":
				store.saved = f.at
				delete(m.prStatuses, m.prs[1].Head.Sha)
				delete(m.nativePending, 1)
			case "replaced":
				status := m.latestStatus(1)
				status.TargetURL += "/other"
				m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
			case "shared":
				m.addPR(3)
				m.prs[3].Base.Ref = "other"
				m.prs[3].Head.Sha = m.prs[1].Head.Sha
				// This grant belongs to a different staging attempt.
				status := m.latestStatus(1)
				status.TargetURL += "/other"
				m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
			default:
				store.saved = f.at
				m.advanceNative()
				if mode == "wrong parent" {
					m.prs[1].MergeParentSHA = "other"
				}
			}
			writes := len(m.statuses)
			e := New(cfg, f, st)
			e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
			if err := e.loadCheckpoint(t.Context()); err != nil && mode != "shared" {
				t.Fatal(err)
			}
			if mode == "withdrawn" {
				if m.latestStatus(1).Status != "error" {
					t.Fatal("success survived withdrawal", m.statuses)
				}
				return
			}
			if len(m.statuses) != writes {
				t.Fatal("overwrote unowned status", m.statuses)
			}
			if mode != "merged" && mode != "wrong parent" {
				return
			}
			if len(e.history.Attempts) != 1 {
				t.Fatal("missing original attempt")
			}
			members := e.history.Attempts[0].Members
			if mode == "merged" && (members[0].ReleasedAt.IsZero() || members[0].MergedAt.IsZero() || members[0].MergedSHA != m.prs[1].MergeCommitSHA) {
				t.Fatal("lost verified merge", members)
			}
			if mode == "wrong parent" && members[0].MergedSHA != "" || members[1].MergedSHA != "" {
				t.Fatal("unverified merge", members)
			}
		})
	}
}

func TestWithdrawnReleaseWithoutTreeVerification(t *testing.T) {
	m := newMock(-1, 1)
	cfg := traceEngine(m, 4).cfg
	f := treeForge{m}
	drive(t, New(cfg, f, m), 2)
	if m.nativePending[1] == "" {
		t.Fatal("missing release")
	}
	m.automerge[1], m.scheduleLive[1] = false, false
	if err := New(cfg, f, m).loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.latestStatus(1).Status != "error" {
		t.Fatal("success survived withdrawal", m.statuses)
	}
}

func TestRestoreDeliveredReleaseBeforeHolds(t *testing.T) {
	m := newMock(-1, 1)
	cfg := traceEngine(m, 4).cfg
	_, controls, q := holdEngine(t, 0, m)
	cfg.Policy.Holds = controls
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	drive(t, New(cfg, f, m), 2)
	if f.at == nil || m.nativePending[1] == "" {
		t.Fatal("missing release")
	}
	store.saved = f.at
	e := New(cfg, f, m)
	if err := e.loadCheckpoint(t.Context()); err != nil || len(e.active) != 1 || e.active[0].releasedPR != 1 {
		t.Fatalf("lost release before hold processing: %v", err)
	}
	if _, err := controls.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "check"}); err != nil {
		t.Fatal(err)
	}
	m.runStatus = "failure"
	if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 1 || m.bounced[1] || m.latestStatus(1).Status != "success" {
		t.Fatalf("lost in-flight merge after hold: %v, %v", err, m.statuses)
	}
}

func TestReuseStagedCheckpoint(t *testing.T) {
	m := newMock(-1, 1, 2)
	cfg := traceEngine(m, 4).cfg
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	e := New(cfg, f, m)
	drive(t, e, 1)
	writes := store.saves
	drive(t, e, 1)
	if m.nativePending[1] == "" || store.saves != writes+1 {
		t.Fatalf("expected only the end-of-tick save, writes=%d", store.saves-writes)
	}
	m.advanceNative()
	f.at = nil
	writes = store.saves
	drive(t, e, 1)
	if m.nativePending[2] == "" || f.at == nil || store.saves != writes+1 {
		t.Fatalf("second release: writes=%d", store.saves-writes)
	}
	store.saved = f.at
	m.automerge[2], m.scheduleLive[2] = false, false
	if err := New(cfg, f, m).loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.latestStatus(2).Status != "error" || m.latestStatus(1).Status != "success" {
		t.Fatal("wrong release revoked", m.statuses)
	}
}

func TestWithdrawnReleaseBeforeEndOfTick(t *testing.T) {
	m := newMock(-1, 1)
	cfg := traceEngine(m, 4).cfg
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	drive(t, New(cfg, f, m), 2)
	if f.at == nil || m.nativePending[1] == "" {
		t.Fatal("missing release")
	}
	store.saved = f.at
	old := m.prs[1].Head.Sha
	m.prs[1].Head.Sha = "replacement"
	m.automerge[1], m.scheduleLive[1] = false, false
	if err := New(cfg, f, m).loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	if statuses := m.prStatuses[old]; len(statuses) == 0 || statuses[0].Status != "error" || m.latestStatus(1).Status != "" {
		t.Fatal("success survived crash", m.statuses)
	}
}

func TestWithdrawnReleaseRetriesStatus(t *testing.T) {
	for _, mode := range []string{"cancel", "protection", "close", "restart", "restart verified", "shared"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := traceEngine(m, 4).cfg
			cfg.Policy.VerifyMergeTrees = mode == "restart verified"
			st := &treeStager{mock: m}
			e := New(cfg, treeForge{m}, st)
			drive(t, e, 2)
			if m.nativePending[1] == "" {
				t.Fatal("missing release")
			}
			if mode == "protection" {
				m.protection.RequiredApprovals = 1
			} else {
				m.automerge[1], m.scheduleLive[1] = false, false
			}
			switch mode {
			case "cancel", "protection":
				m.failStatusState, m.failStatusCount = "error", 1
				if err := e.Reconcile(t.Context()); err == nil || m.failStatusCount != 0 {
					t.Errorf("missing revocation failure: %v", err)
				}
			default:
				m.prs[1].State = "closed"
				if mode == "shared" {
					m.addPR(2)
					m.prs[2].Head.Sha = m.prs[1].Head.Sha
					m.prs[2].Base.Ref = "other"
				}
				if mode == "restart" || mode == "restart verified" {
					e = New(cfg, treeForge{m}, st)
				}
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			want := "error"
			if mode == "shared" {
				want = "success"
			}
			if m.latestStatus(1).Status != want {
				t.Fatalf("want %s, got %v", want, m.statuses)
			}
		})
	}
}

func TestWithdrawnReleasePreservesOtherDecisions(t *testing.T) {
	for _, mode := range []string{"cancel", "push", "shared"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			e, _, _ := holdEngine(t, 0, m)
			e.fc = treeForge{m}
			drive(t, e, 2)
			if m.nativePending[1] == "" {
				t.Fatal("missing release")
			}
			m.automerge[1], m.scheduleLive[1] = false, false
			// Another attempt owns the grant on the original commit.
			head := m.prs[1].Head.Sha
			status := m.latestStatus(1)
			status.TargetURL += "/other"
			m.prStatuses[head] = []forge.CommitStatus{status}
			switch mode {
			case "shared":
				m.addPR(2)
				m.prs[2].Base.Ref = "other"
				m.prs[2].Head.Sha = head
			case "push":
				m.prs[1].Head.Sha = "replacement"
				m.prStatuses["replacement"] = []forge.CommitStatus{status}
			}
			writes := len(m.statuses)
			if err := e.Reconcile(t.Context()); err != nil || len(m.statuses) != writes || len(e.active) != 0 {
				t.Fatalf("withdrawal: %v, statuses %v, active %d", err, m.statuses, len(e.active))
			}
		})
	}
}

func TestTimeoutResumesAfterRevocation(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	e.fc = treeForge{m}
	drive(t, e, 2)
	if len(e.active) != 1 || m.nativePending[1] == "" {
		t.Fatal("missing release")
	}
	// The forge accepted the revocation, but its response was lost.
	status := m.latestStatus(1)
	status.Status, status.Description = "error", statusDescription("Merge did not complete")
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
	e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
	if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 0 || len(e.pending) != 1 {
		t.Fatalf("recovery did not finish: %v, %v", err, m.statuses)
	}
}

func TestTimeoutPreservesUnownedStatus(t *testing.T) {
	for _, mode := range []string{"shared", "replaced", "missing URL"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			cfg := traceEngine(m, 4).cfg
			_, cfg.Policy.Holds, _ = holdEngine(t, 0, m)
			cfg.Policy.VerifyMergeTrees = mode != "missing URL"
			e := New(cfg, treeForge{m}, &treeStager{mock: m})
			drive(t, e, 2)
			if m.nativePending[1] == "" {
				t.Fatal("missing release")
			}
			if mode == "shared" {
				m.addPR(3)
				m.prs[3].Base.Ref = "other"
				m.prs[3].Head.Sha = m.prs[1].Head.Sha
				// This grant belongs to a different staging attempt.
				status := m.latestStatus(1)
				status.TargetURL += "/other"
				m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
			} else {
				status := m.latestStatus(1)
				status.TargetURL += "/other"
				if mode == "missing URL" {
					status.TargetURL = ""
				}
				m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{status}
			}
			e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
			writes := len(m.statuses)
			if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 0 || len(e.pending) != 1 || len(e.pending[0]) != 1 || e.pending[0][0] != 2 {
				t.Fatalf("recovery blocked the remaining PR: %v, pending %v", err, e.pending)
			}
			if len(m.statuses) != writes {
				t.Fatal("overwrote status", m.statuses)
			}
		})
	}
}
